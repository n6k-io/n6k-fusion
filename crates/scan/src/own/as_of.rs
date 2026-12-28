//! `ASOF JOIN`: each row of the left beside the nearest of the right, of those that every condition is true of.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray, BooleanArray, RecordBatchOptions, UInt32Array};
use datafusion::arrow::compute::{concat_batches, take};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::row::{Row, RowConverter, Rows, SortField};
use datafusion::common::float_semantics::normalize_floats;
use datafusion::common::{DFSchema, internal_err};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::builder::build_join_schema;
use datafusion::logical_expr::type_coercion::binary::comparison_coercion;
use datafusion::logical_expr::utils::split_conjunction_owned;
use datafusion::logical_expr::{BinaryExpr, Expr, ExprSchemable, JoinType, Operator, binary_expr};
use datafusion::physical_plan::PhysicalExpr;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_common::memory::{ClientMemory, Reservation, RowReservation};

use super::{BATCH_ROWS, Batches};
use crate::error::{self, ErrorKind};
use crate::memory::exhausted;
use crate::pause::pause;

/// Its expressions are those of the left that are to be equal, those of the right, the left's and the right's that are
/// compared, and then, over the columns of both, what else is to be true, if anything.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AsOf {
    kind: JoinType,
    /// `<`, `<=`, `>` or `>=`.
    op: Operator,
    /// Of each pair that is to be equal: whether two NULLs are.
    equal_nulls: Vec<bool>,
}

type Physical = Arc<dyn PhysicalExpr>;

impl AsOf {
    /// `on` is over the columns of both.
    pub fn read(kind: JoinType, on: Expr, left: &DFSchema, right: &DFSchema) -> Result<(Self, Vec<Expr>)> {
        let wrong = |what: String| error::of(ErrorKind::Invalid, what);
        let is_of = |expr: &Expr, side: &DFSchema| {
            let columns = expr.column_refs();
            !columns.is_empty() && columns.iter().all(|column| side.is_column_from_schema(column))
        };
        let (mut lefts, mut rights, mut equal_nulls) = (Vec::new(), Vec::new(), Vec::new());
        let (mut nearest, mut others): (Option<(Expr, Operator, Expr)>, Vec<Expr>) = (None, Vec::new());
        for part in split_conjunction_owned(on) {
            let pair = match &part {
                Expr::BinaryExpr(BinaryExpr { left: a, op, right: b }) if is_of(a, left) && is_of(b, right) => {
                    Some((a.as_ref().clone(), *op, b.as_ref().clone()))
                }
                Expr::BinaryExpr(BinaryExpr { left: a, op, right: b }) if is_of(a, right) && is_of(b, left) => {
                    op.swap().map(|op| (b.as_ref().clone(), op, a.as_ref().clone()))
                }
                _ => None,
            };
            match pair {
                Some((a, op @ (Operator::Eq | Operator::IsNotDistinctFrom), b)) => {
                    let [a, b] = alike(a, b, left, right)?;
                    lefts.push(a);
                    rights.push(b);
                    equal_nulls.push(op == Operator::IsNotDistinctFrom);
                }
                Some((a, op @ (Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq), b))
                    if nearest.is_none() =>
                {
                    let [a, b] = alike(a, b, left, right)?;
                    nearest = Some((a, op, b));
                }
                _ => others.push(part),
            }
        }
        let (a, op, b) = nearest.ok_or_else(|| wrong("an as-of join compares nothing by <, <=, > or >=".to_owned()))?;
        let exprs = lefts.into_iter().chain(rights).chain([a, b]);
        let exprs = exprs.chain(others.into_iter().reduce(Expr::and)).collect();
        Ok((Self { kind, op, equal_nulls }, exprs))
    }

    pub fn kind(&self) -> JoinType {
        self.kind
    }

    /// What `read` was given, of its expressions.
    pub fn on(&self, exprs: &[Expr]) -> Expr {
        let count = self.equal_nulls.len();
        let equal = self.equal_nulls.iter().enumerate().map(|(at, equal_nulls)| {
            let op = if *equal_nulls { Operator::IsNotDistinctFrom } else { Operator::Eq };
            binary_expr(exprs[at].clone(), op, exprs[count + at].clone())
        });
        let nearest = binary_expr(exprs[2 * count].clone(), self.op, exprs[2 * count + 1].clone());
        let all = equal.chain([nearest]).chain(exprs.get(self.keys()).cloned());
        all.reduce(Expr::and).expect("there is what is nearest")
    }

    pub fn keys(&self) -> usize {
        2 * self.equal_nulls.len() + 2
    }

    pub fn schema(&self, left: &DFSchema, right: &DFSchema) -> Result<DFSchema> {
        build_join_schema(left, right, &self.kind)
    }

    pub fn plan(
        &self,
        exprs: &[Expr],
        left: &DFSchema,
        right: &DFSchema,
        plan: impl Fn(&Expr, &DFSchema) -> Result<Physical>,
    ) -> Result<Vec<Physical>> {
        let (equal, keys) = (self.equal_nulls.len(), self.keys());
        let both = left.join(right)?;
        let over = |at: usize| match at {
            at if at < equal || at == keys - 2 => left,
            at if at < keys => right,
            _ => &both,
        };
        exprs.iter().enumerate().map(|(at, expr)| plan(expr, over(at))).collect()
    }

    pub fn matched(
        &self,
        (left, right): (Batches, Batches),
        [of_left, of_right]: [SchemaRef; 2],
        exprs: Vec<Physical>,
        schema: SchemaRef,
        memory: Arc<ClientMemory>,
    ) -> Batches {
        let join = self.clone();
        let started = async move {
            let mut counted = RowReservation::within(Reservation::new(memory));
            let mut batches = Vec::new();
            let mut right = right;
            while let Some(batch) = right.try_next().await? {
                counted.add(&batch).map_err(exhausted)?;
                batches.push(batch);
            }
            let rows = concat_batches(&of_right, &batches)?;
            counted.add(&rows).map_err(exhausted)?;
            drop(batches);
            let matching = Matching::new(join, exprs, rows, of_left, schema, counted)?;
            Ok::<_, DataFusionError>(
                futures::stream::try_unfold((matching, Some(left)), |(mut matching, left)| async move {
                    let Some(mut left) = left else { return Ok::<_, DataFusionError>(None) };
                    match left.try_next().await? {
                        Some(batch) => Ok(Some((vec![matching.beside(&batch).await?], (matching, Some(left))))),
                        None => Ok(Some((matching.unmatched()?, (matching, None)))),
                    }
                })
                .map_ok(|batches| futures::stream::iter(batches.into_iter().map(Ok)))
                .try_flatten(),
            )
        };
        futures::stream::once(started).try_flatten().boxed()
    }
}

/// Both, of one type.
fn alike(a: Expr, b: Expr, left: &DFSchema, right: &DFSchema) -> Result<[Expr; 2]> {
    let (of_a, of_b) = (a.get_type(left)?, b.get_type(right)?);
    if of_a == of_b {
        return Ok([a, b]);
    }
    let Some(of) = comparison_coercion(&of_a, &of_b) else {
        return Err(error::of(ErrorKind::Invalid, format!("an as-of join compares a {of_a} with a {of_b}")));
    };
    Ok([a.cast_to(&of, left)?, b.cast_to(&of, right)?])
}

/// How the values of either side are put as bytes, which compare as they do.
struct Converters {
    /// `None` where none are to be equal.
    equal: Option<RowConverter>,
    nearest: RowConverter,
    /// Of each pair that is to be equal: whether two NULLs are.
    equal_nulls: Vec<bool>,
}

struct Keys {
    equal: Option<Rows>,
    nearest: Rows,
    /// Whether each row may match any.
    may: Vec<bool>,
}

impl Keys {
    fn equal(&self, row: usize) -> &[u8] {
        self.equal.as_ref().map_or(&[], |rows| rows.row(row).data())
    }
}

impl Converters {
    fn new(equal: &[Physical], nearest: &Physical, equal_nulls: Vec<bool>, schema: &SchemaRef) -> Result<Self> {
        let of = |expr: &Physical| Ok(SortField::new(expr.data_type(schema)?));
        let fields = equal.iter().map(of).collect::<Result<Vec<_>>>()?;
        let equal = (!fields.is_empty()).then(|| RowConverter::new(fields)).transpose()?;
        Ok(Self { equal, nearest: RowConverter::new(vec![of(nearest)?])?, equal_nulls })
    }

    fn keys(&self, equal: &[Physical], nearest: &Physical, batch: &RecordBatch) -> Result<Keys> {
        let values = |of: &Physical| of.evaluate(batch)?.into_array(batch.num_rows()).map(|of| normalize_floats(&of));
        let equal = equal.iter().map(values).collect::<Result<Vec<_>>>()?;
        let nearest = values(nearest)?;
        let apart = equal.iter().zip(&self.equal_nulls).filter(|(_, equal_nulls)| !**equal_nulls).map(|(of, _)| of);
        let nulls: Vec<_> = apart.chain([&nearest]).filter_map(|of| of.logical_nulls()).collect();
        Ok(Keys {
            may: (0..batch.num_rows()).map(|row| nulls.iter().all(|nulls| nulls.is_valid(row))).collect(),
            equal: self.equal.as_ref().map(|converter| converter.convert_columns(&equal)).transpose()?,
            nearest: self.nearest.convert_columns(&[nearest])?,
        })
    }
}

struct Matching {
    join: AsOf,
    exprs: Vec<Physical>,
    converters: Converters,
    /// Of the right.
    rows: RecordBatch,
    keys: Keys,
    /// The rows of the right whose equal values are alike, nearest last.
    alike: HashMap<Box<[u8]>, Vec<u32>>,
    is_matched: Vec<bool>,
    of_left: SchemaRef,
    /// The columns of both, as `exprs` are over them.
    both: SchemaRef,
    schema: SchemaRef,
    _counted: RowReservation,
}

impl Matching {
    fn new(
        join: AsOf,
        exprs: Vec<Physical>,
        rows: RecordBatch,
        of_left: SchemaRef,
        schema: SchemaRef,
        counted: RowReservation,
    ) -> Result<Self> {
        let count = join.equal_nulls.len();
        let (equal, nearest) = (&exprs[count..2 * count], &exprs[2 * count + 1]);
        let converters = Converters::new(equal, nearest, join.equal_nulls.clone(), &rows.schema())?;
        let keys = converters.keys(equal, nearest, &rows)?;
        let mut alike: HashMap<Box<[u8]>, Vec<u32>> = HashMap::new();
        for row in (0..rows.num_rows()).filter(|row| keys.may[*row]) {
            alike.entry(keys.equal(row).into()).or_default().push(row as u32);
        }
        // Of those as near, the first there is comes last.
        let is_below = matches!(join.op, Operator::Gt | Operator::GtEq);
        for rows in alike.values_mut() {
            rows.sort_by(|a, b| {
                let (of_a, of_b) = (keys.nearest.row(*a as usize), keys.nearest.row(*b as usize));
                let order = if is_below { of_a.cmp(&of_b) } else { of_b.cmp(&of_a) };
                order.then(b.cmp(a))
            });
        }
        let both = of_left.fields().iter().chain(rows.schema().fields()).cloned().collect::<Vec<_>>();
        Ok(Self {
            is_matched: vec![false; rows.num_rows()],
            both: Arc::new(Schema::new(both)),
            _counted: counted,
            join,
            exprs,
            converters,
            rows,
            keys,
            alike,
            of_left,
            schema,
        })
    }

    /// How many of `rows`, which are alike and nearest last, are on the right side of `of`.
    fn reached(&self, rows: &[u32], of: Row<'_>) -> usize {
        rows.partition_point(|row| {
            let own = self.keys.nearest.row(*row as usize);
            match self.join.op {
                Operator::GtEq => own <= of,
                Operator::Gt => own < of,
                Operator::LtEq => own >= of,
                _ => own > of,
            }
        })
    }

    /// The rows of `batch`, of the left, beside those they match.
    async fn beside(&mut self, batch: &RecordBatch) -> Result<RecordBatch> {
        let count = self.join.equal_nulls.len();
        let keys = self.converters.keys(&self.exprs[..count], &self.exprs[2 * count], batch)?;
        // Of each row: those alike, and how many of them are still to be tried, the last first.
        let mut tried: Vec<(u32, &[u32])> = Vec::new();
        for row in (0..batch.num_rows()).filter(|row| keys.may[*row]) {
            let Some(rows) = self.alike.get(keys.equal(row)) else { continue };
            let count = self.reached(rows, keys.nearest.row(row));
            tried.push((row as u32, &rows[..count]));
        }
        let mut found: Vec<Option<u32>> = vec![None; batch.num_rows()];
        let more = self.exprs.get(self.join.keys());
        while !tried.is_empty() {
            tried.retain(|(_, rows)| !rows.is_empty());
            let mut left = Vec::new();
            for some in tried.chunks(BATCH_ROWS) {
                pause().await;
                let pairs = some.iter().map(|(row, rows)| (*row, rows[rows.len() - 1])).collect::<Vec<_>>();
                let holds = match more {
                    Some(more) => Some(self.holds(more, batch, &pairs)?),
                    None => None,
                };
                for (at, (row, right)) in pairs.into_iter().enumerate() {
                    if holds.as_ref().is_none_or(|holds| holds.is_valid(at) && holds.value(at)) {
                        found[row as usize] = Some(right);
                    } else {
                        let rows = some[at].1;
                        left.push((row, &rows[..rows.len() - 1]));
                    }
                }
            }
            tried = left;
        }
        found.iter().flatten().for_each(|row| self.is_matched[*row as usize] = true);
        let (lefts, rights): (Vec<u32>, Vec<Option<u32>>) = match self.join.kind {
            JoinType::Left | JoinType::Full => ((0..batch.num_rows() as u32).collect(), found),
            _ => (0..).zip(found).filter(|(_, found)| found.is_some()).unzip(),
        };
        let columns = [(batch, UInt32Array::from(lefts)), (&self.rows, UInt32Array::from(rights))];
        self.put(&self.schema, columns)
    }

    fn put(&self, schema: &SchemaRef, sides: [(&RecordBatch, UInt32Array); 2]) -> Result<RecordBatch> {
        let count = RecordBatchOptions::new().with_row_count(Some(sides[0].1.len()));
        let columns = sides.iter().flat_map(|(rows, at)| rows.columns().iter().map(move |of| take(of, at, None)));
        Ok(RecordBatch::try_new_with_options(Arc::clone(schema), columns.collect::<Result<_, _>>()?, &count)?)
    }

    fn holds(&self, more: &Physical, batch: &RecordBatch, pairs: &[(u32, u32)]) -> Result<BooleanArray> {
        let (lefts, rights): (Vec<u32>, Vec<u32>) = pairs.iter().copied().unzip();
        let both = self.put(&self.both, [(batch, lefts.into()), (&self.rows, rights.into())])?;
        let holds = more.evaluate(&both)?.into_array(pairs.len())?;
        match holds.as_boolean_opt() {
            Some(holds) => Ok(holds.clone()),
            None => internal_err!("a condition is true or false"),
        }
    }

    /// Those of the right that no row of the left has met, where the join is to give them.
    fn unmatched(&self) -> Result<Vec<RecordBatch>> {
        if !matches!(self.join.kind, JoinType::Right | JoinType::Full) {
            return Ok(Vec::new());
        }
        let rest: Vec<u32> = (0..).zip(&self.is_matched).filter(|(_, is)| !**is).map(|(row, _)| row).collect();
        let none = RecordBatch::new_empty(Arc::clone(&self.of_left));
        let some = |some: &[u32]| {
            let nulls = UInt32Array::new_null(some.len());
            self.put(&self.schema, [(&none, nulls), (&self.rows, some.to_vec().into())])
        };
        rest.chunks(BATCH_ROWS).map(some).collect()
    }
}

#[cfg(test)]
mod tests {
    use std::task::{Context, Poll, Waker};

    use datafusion::arrow::array::Int64Array;
    use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder, col};
    use datafusion::prelude::SessionContext;

    use super::*;
    use crate::own::{Does, Own};

    fn numbers(name: &str) -> LogicalPlan {
        let context = SessionContext::new();
        let ids = Arc::new(Int64Array::from_iter_values(0..500));
        let table = context.read_batch(RecordBatch::try_from_iter([(name, ids as _)]).unwrap()).unwrap();
        LogicalPlanBuilder::from(table.into_optimized_plan().unwrap()).build().unwrap()
    }

    /// Each row of the left is beside that which is 400 before it.
    #[test]
    fn it_pauses_as_it_looks_further() {
        let (left, right) = (numbers("a"), numbers("b"));
        let on = col("a").gt(col("b")).and((col("a") - col("b")).gt_eq(datafusion::logical_expr::lit(400_i64)));
        let (join, exprs) = AsOf::read(JoinType::Inner, on, left.schema(), right.schema()).unwrap();
        let plan = Own::over(Does::AsOf(join), vec![left, right], exprs).unwrap();
        let context = SessionContext::new_with_state(crate::state().unwrap());
        let run = async { context.execute_logical_plan(plan).await?.execute_stream().await };
        let mut given = futures::executor::block_on(run).unwrap();
        let mut task = Context::from_waker(Waker::noop());
        let (mut pauses, mut rows) = (0, 0);
        loop {
            match given.poll_next_unpin(&mut task) {
                Poll::Ready(Some(batch)) => rows += batch.unwrap().num_rows(),
                Poll::Ready(None) => break,
                Poll::Pending => pauses += 1,
            }
        }
        assert_eq!(rows, 100);
        assert!(pauses >= 400, "{pauses}");
    }
}
