//! The columns of one table, unqualified, as grants name them.

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, DFSchema};
use datafusion::error::Result;
use datafusion::logical_expr::Expr;

use crate::write::coerced;

/// `expr` over the columns of `schema`, typed and simplified as DataFusion does a plan's.
pub fn typed(expr: &Expr, schema: &SchemaRef) -> Result<Expr> {
    let schema = Arc::new(DFSchema::try_from(schema.as_ref().clone())?);
    let expr = expr.clone().transform(|e| match e {
        Expr::Column(c) => Ok(Transformed::yes(Expr::Column(Column::from_name(c.name)))),
        other => Ok(Transformed::no(other)),
    })?;
    coerced(expr.data, &schema)
}
