//! A source's tables, as DataFusion reads them: only the rows a grant shows are ever its to run anything on.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, Int64Array};
use datafusion::arrow::compute::{concat_batches, filter_record_batch};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, DFSchema};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::utils::split_conjunction_owned;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType, lit};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use datafusion::prelude::SessionContext;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_common::context::{self, Scope};
use n6k_fusion_common::memory::{self, Reservation, RowReservation};
use n6k_fusion_protocol::provider::ROW_ID;

use crate::changes::condition;
use crate::error::external;
use crate::grants::Grants;
use crate::memory::exhausted;
use crate::scanned::{ScannedRows, Source, SourceTable};

/// What a statement may read, under grants that are bound.
pub struct Tables {
    source: Arc<dyn Source>,
    tables: Vec<SourceTable>,
    grants: Grants,
    row_ids: Arc<RowIds>,
    scope: Scope,
}

impl Tables {
    pub fn new(source: Arc<dyn Source>, grants: Grants, row_ids: Arc<RowIds>) -> Self {
        let tables = source.tables();
        Self { source, tables, grants, row_ids, scope: context::current().unwrap_or_default() }
    }

    pub fn grants(&self) -> &Grants {
        &self.grants
    }

    pub fn find(&self, schema: &str, name: &str) -> Option<&SourceTable> {
        self.tables.iter().find(|table| table.schema == schema && table.name == name)
    }

    /// The rows of `table` that its `select` grant shows, whole, with their `ROW_ID` if they have one.
    pub async fn all(&self, table: &SourceTable) -> Result<(RecordBatch, RowReservation)> {
        let filter = match self.grants.select(&table.schema, &table.name) {
            Some(filter) => filter.cloned(),
            None => Some(lit(false)),
        };
        let answer = table.readable();
        let scan = Scan { of: self.visible(table, filter), answer: Arc::clone(&answer), hints: Vec::new() };
        let (batches, mut kept) = scan.rows().await?;
        let all = concat_batches(&answer, &batches)?;
        kept.add(&all).map_err(exhausted)?;
        drop(batches);
        kept.recount([&all]).map_err(exhausted)?;
        Ok((all, kept))
    }

    fn visible(&self, table: &SourceTable, visible: Option<Expr>) -> Visible {
        Visible {
            source: Arc::clone(&self.source),
            table: table.clone(),
            readable: table.readable(),
            visible,
            row_ids: Arc::clone(&self.row_ids),
            scope: self.scope.clone(),
        }
    }

    /// `None` where no row of it may be read.
    pub fn get(&self, schema: &str, name: &str) -> Option<Arc<dyn TableProvider>> {
        let visible = self.grants.select(schema, name)?.cloned();
        Some(Arc::new(self.visible(self.find(schema, name)?, visible)))
    }

    pub fn why_broken(&self, schema: &str, name: &str) -> Option<String> {
        self.grants.why_broken(schema, name)
    }
}

/// `table`, of only the rows that meet `condition` too, over its columns; `None` for one that is not a source's.
pub fn narrowed(table: &Arc<dyn TableProvider>, condition: &Expr) -> Option<Arc<dyn TableProvider>> {
    let of = (table.as_ref() as &dyn std::any::Any).downcast_ref::<Visible>()?;
    let condition = condition.clone().transform(|e| match e {
        Expr::Column(c) => Ok(Transformed::yes(Expr::Column(Column::from_name(c.name)))),
        other => Ok(Transformed::no(other)),
    });
    let condition = condition.ok()?.data;
    let visible = Some(match &of.visible {
        Some(visible) => visible.clone().and(condition),
        None => condition,
    });
    Some(Arc::new(Visible { visible, ..of.clone() }))
}

/// The `ROW_ID` given to each row of a table so far, by its primary key. One holds for its transaction.
#[derive(Default)]
pub struct RowIds {
    given: Mutex<HashMap<(String, String), HashMap<OwnedRow, i64>>>,
    kept: Mutex<Vec<Reservation>>,
}

/// Beside a row's key, in the map that gives its `ROW_ID`.
const ROW_ID_BYTES: usize = 96;

impl RowIds {
    /// Those of `rows`, which have the primary key of `table`.
    fn assign(&self, table: &SourceTable, rows: &RecordBatch) -> Result<ArrayRef> {
        let schema = rows.schema();
        let keys = table.primary_keys.iter().map(|key| schema.index_of(key)).collect::<Result<Vec<_>, _>>()?;
        let keys = rows.project(&keys)?;
        let fields = keys.columns().iter().map(|c| SortField::new(c.data_type().clone())).collect();
        let rows = RowConverter::new(fields)?.convert_columns(keys.columns())?;
        let mut tables = self.given.lock().expect("row ids lock poisoned");
        let ids = tables.entry((table.schema.clone(), table.name.clone())).or_default();
        let new = rows.iter().filter(|row| !ids.contains_key(&row.owned()));
        let held = memory::reservation();
        held.try_grow(new.map(|row| row.data().len() + ROW_ID_BYTES).sum()).map_err(exhausted)?;
        self.kept.lock().expect("row ids lock poisoned").push(held);
        let given = rows.iter().map(|row| {
            let next = ids.len() as i64;
            *ids.entry(row.owned()).or_insert(next)
        });
        Ok(Arc::new(given.collect::<Int64Array>()))
    }
}

/// The rows of a table that meet `visible`.
#[derive(Clone)]
struct Visible {
    source: Arc<dyn Source>,
    table: SourceTable,
    readable: SchemaRef,
    visible: Option<Expr>,
    row_ids: Arc<RowIds>,
    /// The client's. DataFusion may read them on a task of its own, where none is current.
    scope: Scope,
}

impl fmt::Debug for Visible {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.table.schema, self.table.name)
    }
}

#[async_trait]
impl TableProvider for Visible {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.readable)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// The source may use them to read less. Each still runs above this, on the rows it gives.
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let all = &self.readable;
        let answer = projection.map_or_else(|| Ok(Arc::clone(all)), |at| all.project(at).map(Arc::new))?;
        let rows = Scan { of: self.clone(), answer: Arc::clone(&answer), hints: filters.to_vec() };
        Ok(Arc::new(StreamingTableExec::try_new(answer, vec![Arc::new(rows)], None, [], false, limit)?))
    }
}

#[derive(Clone, Debug)]
struct Scan {
    of: Visible,
    /// The columns it gives.
    answer: SchemaRef,
    hints: Vec<Expr>,
}

impl PartitionStream for Scan {
    fn schema(&self) -> &SchemaRef {
        &self.answer
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let scan = self.clone();
        let rows = async move {
            let scope = scan.of.scope.clone();
            let (shown, rows) = context::scope(scope.clone(), scan.open()).await?;
            Ok::<_, DataFusionError>(match rows {
                ScannedRows::Held { batches, shared } => {
                    let held = context::scope(scope, async { shown.held(batches, shared) });
                    let (batches, kept) = held.await?;
                    futures::stream::iter(batches).map_ok_kept(kept).boxed()
                }
                ScannedRows::Stream(batches) => batches.map(move |batch| shown.of(&batch.map_err(external)?)).boxed(),
            })
        };
        let rows = futures::stream::once(rows).try_flatten();
        Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&self.answer), rows))
    }
}

/// Batches, whose memory is counted until all have been taken.
trait Kept {
    fn map_ok_kept(self, kept: RowReservation) -> impl futures::Stream<Item = Result<RecordBatch>> + Send;
}

impl<S: futures::Stream<Item = RecordBatch> + Send> Kept for S {
    fn map_ok_kept(self, kept: RowReservation) -> impl futures::Stream<Item = Result<RecordBatch>> + Send {
        self.map(move |batch| {
            let _ = &kept;
            Ok(batch)
        })
    }
}

/// What a scan gives of a source's rows.
struct Shown {
    table: SourceTable,
    row_ids: Arc<RowIds>,
    answer: SchemaRef,
    /// Of the source's rows.
    schema: SchemaRef,
    check: Option<Arc<dyn PhysicalExpr>>,
    numbered: bool,
}

impl Shown {
    fn of(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let mut batch = RecordBatch::try_new(Arc::clone(&self.schema), batch.columns().to_vec())?;
        if let Some(check) = &self.check {
            let keeps = check.evaluate(&batch)?.into_array(batch.num_rows())?;
            batch = filter_record_batch(&batch, condition(&keeps)?)?;
        }
        let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        let ids = self.numbered.then(|| self.row_ids.assign(&self.table, &batch)).transpose()?;
        let given = self.answer.fields().iter().map(|field| match &ids {
            Some(ids) if field.name() == ROW_ID => Ok(Arc::clone(ids)),
            _ => Ok(Arc::clone(batch.column(self.schema.index_of(field.name())?))),
        });
        let given = given.collect::<Result<Vec<_>>>()?;
        Ok(RecordBatch::try_new_with_options(Arc::clone(&self.answer), given, &rows)?)
    }

    /// Each of `batches`, counted.
    fn held(&self, batches: Vec<RecordBatch>, shared: bool) -> Result<(Vec<RecordBatch>, RowReservation)> {
        let mut kept = match shared {
            true => RowReservation::sharing(batches.clone()),
            false => RowReservation::of(&batches).map_err(exhausted)?,
        };
        let mut shown = Vec::new();
        for batch in batches {
            let batch = self.of(&batch)?;
            kept.add(&batch).map_err(exhausted)?;
            shown.push(batch);
        }
        kept.recount(&shown).map_err(exhausted)?;
        Ok((shown, kept))
    }
}

impl Scan {
    /// All of them.
    async fn rows(&self) -> Result<(Vec<RecordBatch>, RowReservation)> {
        let (shown, rows) = self.open().await?;
        match rows {
            ScannedRows::Held { batches, shared } => shown.held(batches, shared),
            ScannedRows::Stream(mut batches) => {
                let (mut all, mut kept) = (Vec::new(), RowReservation::default());
                while let Some(batch) = batches.try_next().await.map_err(external)? {
                    let batch = shown.of(&batch)?;
                    kept.add(&batch).map_err(exhausted)?;
                    all.push(batch);
                }
                Ok((all, kept))
            }
        }
    }

    async fn open(&self) -> Result<(Shown, ScannedRows)> {
        let (table, all) = (&self.of.table, self.of.table.columns.arrow());
        let is_row_id = |column: &str| table.row_ids && column == ROW_ID;
        let wanted: Vec<String> = self.answer.fields().iter().map(|field| field.name().clone()).collect();
        let mut columns: Vec<String> = wanted.iter().filter(|column| !is_row_id(column)).cloned().collect();
        let numbered = columns.len() < wanted.len();
        if numbered {
            columns.extend(table.primary_keys.iter().filter(|key| !wanted.contains(key)).cloned());
        }
        let visible = self.of.visible.as_ref().map(|filter| typed(filter, all)).transpose()?;
        let mut filters = Vec::new();
        if let Some(visible) = &visible {
            for column in visible.column_refs() {
                if !columns.contains(&column.name) {
                    columns.push(column.name.clone());
                }
            }
            filters.extend(split_conjunction_owned(visible.clone()));
        }
        let of_source = |hint: &&Expr| hint.column_refs().iter().all(|column| !is_row_id(&column.name));
        filters.extend(self.hints.iter().filter(of_source).cloned());
        // A scan that needs no columns (`count(*)`) still needs the row count.
        if columns.is_empty() {
            columns.extend(all.fields().first().map(|field| field.name().clone()));
        }
        let rows = self.of.source.scan(&table.schema, &table.name, &columns, &filters, visible.as_ref());
        let rows = rows.await.map_err(external)?;
        let fields =
            columns.iter().map(|column| all.field_with_name(column).cloned()).collect::<Result<Vec<_>, _>>()?;
        let schema = Arc::new(Schema::new(fields));
        let check = visible.map(|filter| {
            SessionContext::new().create_physical_expr(filter, &DFSchema::try_from(schema.as_ref().clone())?)
        });
        let check = check.transpose()?;
        let shown = Shown {
            table: table.clone(),
            row_ids: Arc::clone(&self.of.row_ids),
            answer: Arc::clone(&self.answer),
            schema,
            check,
            numbered,
        };
        Ok((shown, rows))
    }
}

/// `expr` over the columns of `schema`, typed and simplified as DataFusion does a plan's.
pub fn typed(expr: &Expr, schema: &SchemaRef) -> Result<Expr> {
    let schema = Arc::new(DFSchema::try_from(schema.as_ref().clone())?);
    let expr = expr.clone().transform(|e| match e {
        Expr::Column(c) => Ok(Transformed::yes(Expr::Column(Column::from_name(c.name)))),
        other => Ok(Transformed::no(other)),
    })?;
    let context = SimplifyContext::builder().with_schema(Arc::clone(&schema)).with_current_time().build();
    let simplifier = ExprSimplifier::new(context);
    simplifier.simplify(simplifier.coerce(expr.data, &schema)?)
}
