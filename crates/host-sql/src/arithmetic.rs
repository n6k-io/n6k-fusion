//! What DuckDB computes otherwise than DataFusion plans it: `/` of integers, and `unnest` of a series.

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, not_impl_err};
use datafusion::error::Result;
use datafusion::execution::registry::SerializerRegistry;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{
    BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator, Projection, Unnest, UserDefinedLogicalNode, cast,
};
use n6k_fusion_protocol::extension;
use n6k_fusion_scan::Series;

/// `plan`, whose `/` of integers is of fractions.
pub fn divided(plan: LogicalPlan) -> Result<LogicalPlan> {
    let plan = plan.transform_up_with_subqueries(|node| {
        let mut schema = DFSchema::empty();
        for input in node.inputs() {
            schema.merge(input.schema());
        }
        let names = NamePreserver::new(&node);
        let node = node.map_expressions(|expr| {
            let saved = names.save(&expr);
            let divided = expr.transform_up(|expr| {
                let Expr::BinaryExpr(BinaryExpr { left, op: Operator::Divide, right }) = &expr else {
                    return Ok(Transformed::no(expr));
                };
                if !left.get_type(&schema)?.is_integer() || !right.get_type(&schema)?.is_integer() {
                    return Ok(Transformed::no(expr));
                }
                let of = |side: &Expr| Box::new(cast(side.clone(), DataType::Float64));
                Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(of(left), Operator::Divide, of(right)))))
            })?;
            Ok(divided.update_data(|expr| saved.restore(expr)))
        })?;
        // What is below it may give another type now.
        Ok(Transformed::yes(node.data.recompute_schema()?))
    })?;
    Ok(plan.data)
}

/// `plan`, whose unnested series are `Series`.
pub fn with_series(plan: LogicalPlan) -> Result<LogicalPlan> {
    let plan = plan.transform_up_with_subqueries(|node| match node {
        LogicalPlan::Unnest(unnest) => match series(&unnest)? {
            Some(series) => Ok(Transformed::yes(series)),
            None => not_impl_err!(
                "n6k-fusion serves unnest only of one generate_series(a, b) or range(a, b), of two whole numbers"
            ),
        },
        node => Ok(Transformed::no(node)),
    })?;
    Ok(plan.data)
}

fn series(unnest: &Unnest) -> Result<Option<LogicalPlan>> {
    let ([(at, list)], [], LogicalPlan::Projection(projection)) =
        (&unnest.list_type_columns[..], &unnest.struct_type_columns[..], &*unnest.input)
    else {
        return Ok(None);
    };
    let (at, mut exprs) = (*at, projection.expr.clone());
    let Some(Expr::ScalarFunction(call)) = exprs.get(at).map(|expr| expr.clone().unalias()) else { return Ok(None) };
    let inclusive = match call.name() {
        "generate_series" => true,
        "range" => false,
        _ => return Ok(None),
    };
    let [from, to] = &call.args[..] else { return Ok(None) };
    let of = projection.input.schema();
    let are_numbers =
        [from, to].iter().all(|bound| bound.get_type(of).is_ok_and(|of| of.is_integer() || of == DataType::Null));
    if list.depth != 1 || !are_numbers || !unnest.dependency_indices.iter().copied().eq(0..exprs.len()) {
        return Ok(None);
    }
    let bound = |of: &Expr| cast(of.clone(), DataType::Int64);
    exprs[at] = bound(from).alias(unnest.schema.field(at).name());
    exprs.push(bound(to).alias("n6k series to"));
    let input = LogicalPlan::Projection(Projection::try_new(exprs, Arc::clone(&projection.input))?);
    Series::over(input, extension::Series { at, inclusive }).map(Some)
}

/// Writes a `Series` in a plan.
#[derive(Debug)]
pub struct Writer;

impl SerializerRegistry for Writer {
    fn serialize_logical_plan(&self, node: &dyn UserDefinedLogicalNode) -> Result<Vec<u8>> {
        match node.as_any().downcast_ref::<Series>() {
            Some(series) => Ok(extension::Relation::any(&series.says).value.to_vec()),
            None => not_impl_err!("n6k-fusion does not write a {}", node.name()),
        }
    }

    fn deserialize_logical_plan(&self, name: &str, _: &[u8]) -> Result<Arc<dyn UserDefinedLogicalNode>> {
        not_impl_err!("n6k-fusion does not read a {name} here")
    }
}
