//! A table with only the rows a client may know of.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::catalog::memory::MemTable;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, DFSchema};
use datafusion::datasource::TableType;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::utils::split_conjunction_owned;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_plan::{ExecutionPlan, collect};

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

/// Not a view: DataFusion would merge its filter with a client's and run both on every row, and an
/// error from the client's can tell of a hidden one.
#[derive(Debug)]
pub struct Visible {
    inner: Arc<dyn TableProvider>,
    visible: Expr,
}

impl Visible {
    pub fn new(inner: Arc<dyn TableProvider>, visible: &Expr) -> Result<Self> {
        let visible = typed(visible, &inner.schema())?;
        Ok(Self { inner, visible })
    }
}

#[async_trait]
impl TableProvider for Visible {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = self.inner.schema();
        let wanted = projection.map_or_else(|| (0..schema.fields().len()).collect(), <[usize]>::to_vec);
        let mut read = wanted.clone();
        for column in self.visible.column_refs() {
            let i = schema.index_of(&column.name)?;
            if !read.contains(&i) {
                read.push(i);
            }
        }
        let mut hints = split_conjunction_owned(self.visible.clone());
        hints.extend(filters.iter().cloned());
        let rows = collect(self.inner.scan(state, Some(&read), &hints, None).await?, state.task_ctx()).await?;

        let read_schema = Arc::new(schema.project(&read)?);
        let check = state.create_physical_expr(
            self.visible.clone(),
            &DFSchema::try_from(read_schema.as_ref().clone())?,
        )?;
        let kept: Vec<usize> = (0..wanted.len()).collect();
        let batches = rows
            .iter()
            .map(|batch| {
                let visible = check.evaluate(batch)?.into_array(batch.num_rows())?;
                let visible = visible
                    .as_any()
                    .downcast_ref()
                    .ok_or_else(|| DataFusionError::Plan("a grant's filter is not a condition".to_owned()))?;
                let batch = filter_record_batch(batch, visible)?;
                if kept.is_empty() {
                    let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
                    return Ok(RecordBatch::try_new_with_options(Arc::new(Schema::empty()), Vec::new(), &rows)?);
                }
                Ok(batch.project(&kept)?)
            })
            .collect::<Result<Vec<_>>>()?;
        MemTable::try_new(Arc::new(schema.project(&wanted)?), vec![batches])?.scan(state, None, &[], limit).await
    }
}
