//! What writing a table takes alike in every `Dialect`: each database runs it in statements of its own.

use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use n6k_fusion_core::memory::RowReservation;
use n6k_fusion_core::write::{Action, MERGE_ACTION, Output, Write, typed};

use crate::{Dialect, Scope, Served, Tables, quoted, row_expression};

/// What a statement calls the row it writes, and its source.
pub const ROW: &str = "n6k_row";
pub const FROM: &str = "n6k_from";

pub fn refused(e: String) -> DataFusionError {
    DataFusionError::Execution(e)
}

/// `fields`, named `c0, c1, …`.
pub fn numbered(fields: impl Iterator<Item = Field>) -> SchemaRef {
    let fields = fields.enumerate().map(|(i, field)| field.with_name(format!("c{i}")).with_nullable(true));
    Arc::new(Schema::new(fields.collect::<Vec<_>>()))
}

/// A write, and the columns of its table.
pub struct Writer<'a, D: Dialect> {
    pub tables: &'a Tables<D::Column>,
    pub write: &'a Write,
    pub columns: &'a [D::Column],
}

impl<'a, D: Dialect> Writer<'a, D> {
    pub fn new(tables: &'a Tables<D::Column>, write: &'a Write) -> Result<Self> {
        let columns = tables
            .get(&(write.schema.clone(), write.table.clone()))
            .ok_or_else(|| DataFusionError::Plan(format!("{} is not served", write.name())))?;
        Ok(Self { tables, write, columns })
    }

    pub fn column(&self, name: &str) -> Result<&'a D::Column> {
        let columns: &'a [D::Column] = self.columns;
        columns
            .iter()
            .find(|c| c.name() == name)
            .ok_or_else(|| DataFusionError::Plan(format!("{} has no column {name:?}", self.write.name())))
    }

    pub fn table(&self) -> String {
        format!("{}.{}", quoted(&self.write.schema), quoted(&self.write.table))
    }

    /// A grant's filter on the row a statement calls `row`; `None` for all.
    pub fn granted(&self, filter: Option<&Expr>, row: &str) -> Result<Option<String>> {
        let served = D::served(self.columns);
        filter.map(|f| row_expression::<D>(&typed(f, served.arrow())?, row, self.columns)).transpose()
    }

    /// The columns of the row a statement calls `row`, and of its source, `FROM`, if it has one.
    pub fn scope(&self, row: &str, source: Option<&SchemaRef>) -> Result<Scope<'a, D>> {
        Scope::new(self.columns, row, source.map(|schema| (FROM, schema)))
    }

    /// Rows, called `ROW`, that meet the client's `condition` and that it may reach. A database runs the parts of an
    /// `AND` in an order of its own, and an error from a client's part can tell of a row it may not reach, so a part
    /// that can fail waits for the rest.
    pub fn reached(&self, scope: &Scope<'_, D>, condition: Option<&Expr>, grants: &[Option<&Expr>]) -> Result<String> {
        let reachable = grants.iter().filter_map(|g| self.granted(*g, ROW).transpose()).collect::<Result<Vec<_>>>()?;
        let reachable = reachable.join(" AND ");
        let Some(condition) = condition else {
            return Ok(if reachable.is_empty() { "TRUE".to_owned() } else { reachable });
        };
        let can_fail = scope.can_fail(condition)?;
        let condition = scope.expr(condition)?;
        Ok(match (reachable.is_empty(), can_fail) {
            (true, _) => condition,
            (false, false) => format!("{reachable} AND {condition}"),
            (false, true) => format!("CASE WHEN {reachable} THEN {condition} ELSE FALSE END"),
        })
    }

    /// What a write answers of each row, called `row`: the row, if it is asked back, then whether it keeps to
    /// `policy`, and whether the client may see it.
    pub fn returning(&self, row: &str, policy: Option<&Expr>, new: bool) -> Result<String> {
        let mut items = Vec::new();
        if self.write.returning {
            items.extend(self.columns.iter().map(|c| D::served_column(row, c)));
        }
        let shown = if self.write.returning && new { self.write.select.filter() } else { None };
        for filter in [policy, shown] {
            let keeps = self.granted(filter, row)?;
            items.push(keeps.map_or_else(|| "TRUE".to_owned(), |k| format!("({k}) IS TRUE")));
        }
        Ok(items.join(", "))
    }

    /// Each column `set`, quoted, and its value as the column takes it.
    pub fn assignments(&self, scope: &Scope<'_, D>, set: &[(String, Expr)]) -> Result<Vec<(String, String)>> {
        set.iter()
            .map(|(name, value)| Ok((quoted(name), D::assigned(&scope.expr(value)?, self.column(name)?))))
            .collect()
    }

    /// The columns of what RETURNING answers.
    pub fn returning_schema(&self) -> SchemaRef {
        let mut fields = D::served(self.columns).arrow().fields().to_vec();
        if matches!(self.write.action, Action::Merge(_)) {
            fields.push(Arc::new(Field::new(MERGE_ACTION, DataType::Utf8, true)));
        }
        Arc::new(Schema::new(fields.iter().map(|f| f.as_ref().clone().with_nullable(true)).collect::<Vec<_>>()))
    }

    pub fn rows(&self, batches: Vec<(RecordBatch, RowReservation)>) -> Output {
        let batches = futures::stream::iter(batches.into_iter().map(|(batch, _)| Ok(batch)));
        Output::Rows(Box::pin(RecordBatchStreamAdapter::new(self.returning_schema(), batches)))
    }
}
