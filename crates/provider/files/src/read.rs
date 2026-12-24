//! The rows of a table's files, as they are served: a value that does not fit its column's type fails the read only
//! where the client may see its row.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch, new_null_array};
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::Schema;
use datafusion::common::{Column, DFSchema};
use datafusion::execution::SessionState;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator};
use datafusion::physical_plan::{PhysicalExpr, execute_stream};
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use n6k_fusion_common::types::{ColumnError, Columns, TypeError};
use n6k_fusion_protocol::provider::{Error, ErrorKind};
use n6k_fusion_scan::ScannedRows;

use crate::table::Table;

fn failed(error: impl std::fmt::Display) -> Error {
    Error::new(ErrorKind::Other, error.to_string())
}

/// `columns` of `table`'s rows. Of `filters`, those that cannot fail are used to read less.
pub async fn read(
    state: &SessionState,
    table: &Table,
    columns: &[String],
    filters: &[Expr],
    visible: Option<&Expr>,
) -> Result<ScannedRows, Error> {
    let held = table.files.schema();
    let places = columns.iter().map(|name| held.index_of(name)).collect::<Result<Vec<_>, _>>().map_err(failed)?;
    let served =
        Columns::new(places.iter().map(|at| table.info.columns.iter().nth(*at).expect("one each").clone()).collect());
    let pruning: Vec<Expr> =
        filters.iter().filter_map(|filter| infallible_comparison(filter, &held, &table.info.columns)).collect();
    let plan = table.files.scan(state, Some(&places), &pruning, None).await.map_err(failed)?;
    let rows = execute_stream(plan, state.task_ctx()).map_err(failed)?;
    let check = match visible.filter(|_| table.info.reading_can_fail) {
        Some(visible) => {
            let schema = DFSchema::try_from(served.arrow().as_ref().clone()).map_err(failed)?;
            Some(SessionContext::new().create_physical_expr(visible.clone(), &schema).map_err(failed)?)
        }
        None => None,
    };
    let rows = rows.map(move |batch| fitted(&batch.map_err(failed)?, &served, check.as_ref()));
    Ok(ScannedRows::Stream(rows.boxed()))
}

/// `batch` as `served`. A value that does not fit is an error only in a row `visible` keeps; a row it does not keep is
/// left out.
fn fitted(
    batch: &RecordBatch,
    served: &Columns,
    visible: Option<&Arc<dyn PhysicalExpr>>,
) -> Result<RecordBatch, Error> {
    let Some(visible) = visible else { return Ok(served.fit(batch)?) };
    if let Ok(fitted) = served.fit(batch) {
        return Ok(fitted);
    }
    // Each value that does not fit, as a NULL, and which rows had one.
    let mut unfit = vec![false; batch.num_rows()];
    let mut columns: Vec<ArrayRef> = Vec::new();
    let mut first = None;
    for (at, column) in served.iter().enumerate() {
        let values = batch.column(at);
        let field = batch.schema_ref().field(at).clone();
        match column.data_type.fit_of(&field, values) {
            Ok(values) => columns.push(values),
            Err(error) => {
                let mut each = Vec::new();
                for (row, unfit) in unfit.iter_mut().enumerate() {
                    match column.data_type.fit_of(&field, &values.slice(row, 1)) {
                        Ok(one) => each.push(one),
                        Err(_) => {
                            *unfit = true;
                            each.push(new_null_array(&column.data_type.storage(), 1));
                        }
                    }
                }
                first.get_or_insert(ColumnError { column: column.name.clone(), error });
                let each: Vec<&dyn Array> = each.iter().map(AsRef::as_ref).collect();
                columns.push(datafusion::arrow::compute::concat(&each).map_err(failed)?);
            }
        }
    }
    let fields = served.arrow().fields().iter().map(|field| field.as_ref().clone().with_nullable(true));
    let nulled = RecordBatch::try_new(Arc::new(Schema::new(fields.collect::<Vec<_>>())), columns).map_err(failed)?;
    let keeps = visible.evaluate(&nulled).and_then(|keeps| keeps.into_array(nulled.num_rows())).map_err(failed)?;
    let keeps: &BooleanArray = keeps.as_boolean();
    if (0..nulled.num_rows()).any(|row| unfit[row] && keeps.value(row) && keeps.is_valid(row)) {
        return Err(first.unwrap_or(ColumnError { column: String::new(), error: TypeError::Missing }).into());
    }
    let shown = BooleanArray::from((0..nulled.num_rows()).map(|row| !unfit[row]).collect::<Vec<_>>());
    Ok(served.fit(&filter_record_batch(&nulled, &shown).map_err(failed)?)?)
}

/// `asked`, if it compares a column with a value of the type it is held and served as: that fails on no row, so it may
/// be used to read less.
fn infallible_comparison(asked: &Expr, held: &Schema, served: &Columns) -> Option<Expr> {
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
    let held_as = held.field_with_name(&column.name).ok()?.data_type();
    let served_as = served.get(&column.name)?.data_type.storage();
    let same = *held_as == value.data_type() && *held_as == served_as;
    let bare = |e: &Expr| match e {
        Expr::Column(c) => Box::new(Expr::Column(Column::from_name(&c.name))),
        other => Box::new(other.clone()),
    };
    (compares && same).then(|| Expr::BinaryExpr(BinaryExpr { left: bare(left), op: *op, right: bare(right) }))
}
