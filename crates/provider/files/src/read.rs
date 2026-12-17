use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::common::{Column, DFSchema, ExprSchema};
use datafusion::datasource::TableProvider;
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, SessionState};
use datafusion::logical_expr::utils::{conjunction, split_conjunction};
use datafusion::logical_expr::{BinaryExpr, Expr, Operator};
use datafusion::physical_expr::expressions::Column as Place;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{PhysicalExpr, execute_stream};
use n6k_fusion_core::checked::with_overflow_errors;
use n6k_fusion_core::store::ScanRequest;
use n6k_fusion_core::write::typed;

use crate::table::Table;

pub async fn read(state: &SessionState, table: &Table, scanned: ScanRequest<'_>) -> Result<SendableRecordBatchStream> {
    let ScanRequest { scan, visible, predicate } = scanned;
    let all = &table.info.arrow_schema;
    let visible = visible.map(|v| typed(v, all)).transpose()?;
    let asked: Vec<&Expr> = predicate.into_iter().chain(&scan.filters).flat_map(split_conjunction).collect();
    let wanted =
        scan.projected_schema.fields().iter().map(|f| all.index_of(f.name())).collect::<Result<Vec<_>, _>>()?;

    let mut columns: BTreeSet<usize> = wanted.iter().copied().collect();
    for column in visible.iter().flat_map(Expr::column_refs) {
        columns.insert(all.index_of(&column.name)?);
    }
    let columns: Vec<usize> = columns.into_iter().collect();
    let mut first: Vec<Expr> = visible.iter().flat_map(split_conjunction).cloned().collect();
    first.extend(asked.iter().filter_map(|e| infallible_comparison(e, &scan.projected_schema)));
    let mut plan = table.files.scan(state, Some(&columns), &first, None).await?;
    if let Some(first) = conjunction(first) {
        let schema = DFSchema::try_from(all.project(&columns)?)?;
        plan = Arc::new(FilterExec::try_new(state.create_physical_expr(first, &schema)?, plan)?);
        plan = FilterPushdown::new().optimize(plan, state.config_options())?;
    }

    // No rule may run from here on: one could move what the client asks to before the grant's filter, and an error it
    // makes on a hidden row would tell of it.
    let places = wanted.iter().map(|at| {
        let place = columns.binary_search(at).expect("every wanted column is read");
        let name = all.field(*at).name();
        (Arc::new(Place::new(name, place)) as Arc<dyn PhysicalExpr>, name.clone())
    });
    plan = Arc::new(ProjectionExec::try_new(places.collect::<Vec<_>>(), plan)?);
    if let Some(asked) = conjunction(asked.into_iter().cloned()) {
        let asked = with_overflow_errors(asked, &scan.projected_schema)?.data;
        plan = Arc::new(FilterExec::try_new(state.create_physical_expr(asked, &scan.projected_schema)?, plan)?);
    }
    if scan.skip.is_some() || scan.fetch.is_some() {
        plan = Arc::new(GlobalLimitExec::new(plan, scan.skip.unwrap_or(0), scan.fetch));
    }
    execute_stream(plan, state.task_ctx())
}

/// `asked`, if it compares a column with a value of its type: that fails on no row, so it may be used to read less.
fn infallible_comparison(asked: &Expr, schema: &DFSchema) -> Option<Expr> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = asked else {
        return None;
    };
    let (column, value) = match (left.as_ref(), right.as_ref()) {
        (Expr::Column(column), Expr::Literal(value, _)) | (Expr::Literal(value, _), Expr::Column(column)) => {
            (column, value)
        }
        _ => return None,
    };
    let compares =
        matches!(op, Operator::Eq | Operator::NotEq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq);
    let same = schema.field_from_column(column).is_ok_and(|f| *f.data_type() == value.data_type());
    let bare = |e: &Expr| match e {
        Expr::Column(c) => Box::new(Expr::Column(Column::from_name(&c.name))),
        other => Box::new(other.clone()),
    };
    (compares && same).then(|| Expr::BinaryExpr(BinaryExpr { left: bare(left), op: *op, right: bare(right) }))
}
