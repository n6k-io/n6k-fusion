//! What becomes of a table's rows in an UPDATE, DELETE or MERGE.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, RecordBatch, StringArray, UInt32Array, new_null_array,
};
use datafusion::arrow::compute::{concat_batches, take_record_batch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, UInt32Type};
use datafusion::catalog::memory::MemTable;
use datafusion::common::{DFSchema, JoinType};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::{Expr, ExprSchemable, lit};
use datafusion::optimizer::Optimizer;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use n6k_fusion_common::memory::RowReservation;
use n6k_fusion_protocol::provider::MERGE_ACTION;

use crate::checked::{Checked, with_overflow_errors};
use crate::error::{self, ErrorKind, external};
use crate::memory::{Refused, exhausted, runtime_noting};
use crate::scanned::in_parts;
use crate::table::typed;
use crate::types::{ColumnError, Type};
use crate::write::{Matched, Rows, SOURCE, TARGET, Then, When};

pub(crate) fn condition(values: &ArrayRef) -> Result<&BooleanArray> {
    values.as_any().downcast_ref().ok_or_else(|| DataFusionError::Plan("a filter is not a condition".to_owned()))
}

/// Whether every row of `batch`, of the table's schema, meets `filter`.
pub fn all_meet(batch: &RecordBatch, filter: Option<&Expr>) -> Result<bool> {
    Ok(meeting(batch, filter)?.true_count() == batch.num_rows())
}

fn meeting(batch: &RecordBatch, filter: Option<&Expr>) -> Result<BooleanArray> {
    let Some(filter) = filter else {
        return Ok(BooleanArray::from(vec![true; batch.num_rows()]));
    };
    let schema = batch.schema();
    let check = SessionContext::new()
        .create_physical_expr(typed(filter, &schema)?, &DFSchema::try_from(schema.as_ref().clone())?)?;
    let keeps = check.evaluate(batch)?.into_array(batch.num_rows())?;
    let keeps = condition(&keeps)?;
    Ok((0..keeps.len()).map(|i| Some(keeps.is_valid(i) && keeps.value(i))).collect())
}

/// Rows of the table, whole, and what becomes of them.
#[derive(Default)]
pub struct Changes {
    pub inserts: Vec<RecordBatch>,
    pub updates: Vec<RecordBatch>,
    pub deletes: Vec<RecordBatch>,
}

impl Changes {
    /// What a write that is no INSERT does to `rows` of a table: those its client may see, with their `ROW_ID` if they
    /// have one, which the changes then have too. `merges`: to change one twice is an error.
    pub async fn of(
        rows: &RecordBatch,
        source: Option<&Rows>,
        condition: Option<Expr>,
        whens: &[When],
        merges: bool,
        grants: (Option<&Expr>, Option<&Expr>),
    ) -> Result<Self> {
        let refused = Refused::default();
        let found =
            async { Pairs::find(rows, source, condition, whens, &refused).await?.changes(rows, whens, merges, grants) };
        found.await.map_err(|error| refused.explain(error))
    }

    /// Without any column but the first so many.
    pub fn with_first_columns(mut self, columns: usize) -> Result<Self> {
        let places: Vec<usize> = (0..columns).collect();
        for batch in [&mut self.inserts, &mut self.updates, &mut self.deletes].into_iter().flatten() {
            *batch = batch.project(&places)?;
        }
        Ok(self)
    }

    /// An error, if a new row is not what its grants say it must be, or is one its client asks back and may not see.
    pub fn check(&self, write: &Policies) -> Result<()> {
        for (batches, verb, policy) in
            [(&self.inserts, "insert", write.insert), (&self.updates, "update", write.update)]
        {
            for batch in batches {
                if !all_meet(batch, policy)? {
                    let message = format!("a row breaks the {verb} policy on {}.{}", write.schema, write.table);
                    return Err(error::of(ErrorKind::Permission, message));
                }
                if !all_meet(batch, write.shown)? {
                    let of = format!("{}.{}", write.schema, write.table);
                    let message = format!("RETURNING would show a row the select policy on {of} hides");
                    return Err(error::of(ErrorKind::Permission, message));
                }
            }
        }
        Ok(())
    }
}

/// What the new rows of a table must be.
pub struct Policies<'a> {
    pub schema: &'a str,
    pub table: &'a str,
    pub insert: Option<&'a Expr>,
    pub update: Option<&'a Expr>,
    /// Of a write that answers with its rows.
    pub shown: Option<&'a Expr>,
}

impl Changes {
    pub fn count(&self) -> usize {
        [&self.inserts, &self.updates, &self.deletes].into_iter().flatten().map(RecordBatch::num_rows).sum()
    }

    /// What a write that returns its rows answers with: these, which have the columns of `table`.
    pub fn returned(&self, table: &SchemaRef, merges: bool, kept: &[Arc<RowReservation>]) -> Result<Rows> {
        let mut fields = table.fields().to_vec();
        if merges {
            fields.push(Arc::new(Field::new(MERGE_ACTION, DataType::Utf8, true)));
        }
        let schema = Arc::new(Schema::new(fields));
        let mut batches = Vec::new();
        for (changed, action) in [(&self.inserts, "INSERT"), (&self.updates, "UPDATE"), (&self.deletes, "DELETE")] {
            for batch in changed {
                let mut columns = batch.columns().to_vec();
                if merges {
                    columns.push(Arc::new(StringArray::from(vec![action; batch.num_rows()])));
                }
                batches.push(RecordBatch::try_new(Arc::clone(&schema), columns)?);
            }
        }
        Ok(Rows { schema, batches, kept: kept.to_vec() })
    }
}

/// Number the rows of each side, so that a pair tells which it is of.
const TARGET_ROW: &str = "n6k target row";
const SOURCE_ROW: &str = "n6k source row";

/// Each row of the table beside each of the source's it meets; rows without one are beside nulls.
struct Pairs {
    batch: RecordBatch,
    schema: DFSchema,
    context: SessionContext,
    _kept: RowReservation,
}

fn numbered(rows: &RecordBatch, number: &str) -> Result<RecordBatch> {
    let mut fields = rows.schema().fields().to_vec();
    fields.push(Arc::new(Field::new(number, DataType::UInt32, true)));
    let mut columns = rows.columns().to_vec();
    columns.push(Arc::new(UInt32Array::from_iter_values(0..rows.num_rows() as u32)));
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

impl Pairs {
    async fn find(
        old: &RecordBatch,
        source: Option<&Rows>,
        on: Option<Expr>,
        whens: &[When],
        refused: &Refused,
    ) -> Result<Self> {
        let rules = Optimizer::new().rules.into_iter().chain([Arc::new(Checked) as _]).collect();
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_optimizer_rules(rules)
            .with_config(in_parts(SessionConfig::new()))
            .with_runtime_env(runtime_noting(refused)?)
            .build();
        let context = SessionContext::new_with_state(state);
        let of = |batch: RecordBatch, name: &str| -> Result<_> {
            context.read_table(Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]])?))?.alias(name)
        };
        let mut kept = RowReservation::default();
        let target = of(numbered(old, TARGET_ROW)?, TARGET)?;
        let on = on.unwrap_or_else(|| lit(true));
        let frame = match source {
            None => target.filter(on)?,
            Some(source) => {
                let fields = source.schema.fields().iter().enumerate();
                let fields = fields.map(|(i, f)| f.as_ref().clone().with_name(format!("c{i}")).with_nullable(true));
                let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
                let batches = source.batches.iter();
                let batches = batches.map(|b| RecordBatch::try_new(Arc::clone(&schema), b.columns().to_vec()));
                let rows = concat_batches(&schema, &batches.collect::<Result<Vec<_>, _>>()?)?;
                if source.batches.len() > 1 {
                    kept.add(&rows).map_err(exhausted)?;
                }
                let source = of(numbered(&rows, SOURCE_ROW)?, SOURCE)?;
                let needs = |matched| whens.iter().any(|w| w.matched == matched);
                let kind = match (needs(Matched::TargetOnly), needs(Matched::SourceOnly)) {
                    (true, true) => JoinType::Full,
                    (true, false) => JoinType::Left,
                    (false, true) => JoinType::Right,
                    (false, false) => JoinType::Inner,
                };
                target.join_on(source, kind, [on])?
            }
        };
        let schema = frame.schema().clone();
        let arrow = Arc::new(schema.as_arrow().clone());
        let mut found = frame.execute_stream().await?;
        let mut batches = Vec::new();
        while let Some(batch) = found.next().await {
            let batch = RecordBatch::try_new(Arc::clone(&arrow), batch?.columns().to_vec())?;
            kept.add(&batch).map_err(exhausted)?;
            batches.push(batch);
        }
        let batch = concat_batches(&arrow, &batches)?;
        kept.add(&batch).map_err(exhausted)?;
        kept.recount([&batch]).map_err(exhausted)?;
        Ok(Self { batch, schema, context, _kept: kept })
    }

    fn rows(&self, number: &str) -> Option<&UInt32Array> {
        self.batch.column_by_name(number).map(|c| c.as_primitive::<UInt32Type>())
    }

    fn evaluate(&self, expr: &Expr, rows: &RecordBatch) -> Result<ArrayRef> {
        let expr = with_overflow_errors(expr.clone(), &self.schema)?.data;
        self.context.create_physical_expr(expr, &self.schema)?.evaluate(rows)?.into_array(rows.num_rows())
    }

    /// What the first clause that fits does to each pair. A clause's grant is of the rows it may reach: one it may
    /// not is left as it is.
    fn changes(
        &self,
        old: &RecordBatch,
        whens: &[When],
        merges: bool,
        grants: (Option<&Expr>, Option<&Expr>),
    ) -> Result<Changes> {
        let targets = self.rows(TARGET_ROW).expect("numbered by `find`");
        let sources = self.rows(SOURCE_ROW);
        let mut left: Vec<u32> = (0..self.batch.num_rows() as u32).collect();
        let mut changes = Changes::default();
        let mut changed = HashSet::new();
        for when in whens {
            let fits = |&pair: &u32| {
                let pair = pair as usize;
                let (target, source) = (targets.is_valid(pair), sources.is_none_or(|s| s.is_valid(pair)));
                match when.matched {
                    Matched::Both => target && source,
                    Matched::SourceOnly => !target,
                    Matched::TargetOnly => !source,
                }
            };
            let (mut taken, mut rest): (Vec<u32>, Vec<u32>) = left.iter().partition(|p| fits(p));
            if let Some(condition_of) = &when.condition {
                let rows = take_record_batch(&self.batch, &UInt32Array::from(taken.clone()))?;
                let holds = self.evaluate(condition_of, &rows)?;
                let holds = condition(&holds)?;
                let mut i = 0;
                taken.retain(|&pair| {
                    let keeps = holds.is_valid(i) && holds.value(i);
                    i += 1;
                    if !keeps {
                        rest.push(pair);
                    }
                    keeps
                });
            }
            left = rest;
            let reach = match when.then {
                Then::Update(_) => grants.0,
                Then::Delete => grants.1,
                Then::Insert(_) | Then::Nothing => None,
            };
            let mut rows = Vec::new();
            if matches!(when.then, Then::Update(_) | Then::Delete) {
                let reached = meeting(old, reach)?;
                for pair in taken {
                    let target = targets.value(pair as usize);
                    if !reached.value(target as usize) {
                        continue;
                    }
                    if changed.insert(target) {
                        rows.push((pair, target));
                    } else if merges {
                        return Err(DataFusionError::Execution(
                            "MERGE would change a row twice: several rows of its source meet it".to_owned(),
                        ));
                    }
                }
            } else {
                rows.extend(taken.into_iter().map(|pair| (pair, 0)));
            }
            if rows.is_empty() {
                continue;
            }
            let pairs = take_record_batch(&self.batch, &UInt32Array::from_iter_values(rows.iter().map(|r| r.0)))?;
            let before = || take_record_batch(old, &UInt32Array::from_iter_values(rows.iter().map(|r| r.1)));
            let schema = old.schema();
            let with = |set: &[(String, Expr)], otherwise: &dyn Fn(usize) -> ArrayRef| -> Result<RecordBatch> {
                let values: BTreeMap<&str, &Expr> = set.iter().map(|(c, e)| (c.as_str(), e)).collect();
                let columns =
                    schema.fields().iter().enumerate().map(|(i, field)| match values.get(field.name().as_str()) {
                        Some(value) => {
                            let values = self.evaluate(value, &pairs)?;
                            let (_, given) = value.to_field(&self.schema)?;
                            let fitted = Type::try_from(field.as_ref()).and_then(|of| of.fit_of(&given, &values));
                            fitted.map_err(|error| external(ColumnError { column: field.name().clone(), error }))
                        }
                        None => Ok(otherwise(i)),
                    });
                Ok(RecordBatch::try_new(Arc::clone(&schema), columns.collect::<Result<Vec<_>>>()?)?)
            };
            match &when.then {
                Then::Insert(set) => {
                    let null = |i: usize| new_null_array(schema.field(i).data_type(), pairs.num_rows());
                    changes.inserts.push(with(set, &null)?);
                }
                Then::Update(set) => {
                    let before = before()?;
                    changes.updates.push(with(set, &|i| Arc::clone(before.column(i)))?);
                }
                Then::Delete => changes.deletes.push(before()?),
                Then::Nothing => {}
            }
        }
        Ok(changes)
    }
}
