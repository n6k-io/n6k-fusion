//! What DuckDB computes otherwise than DataFusion plans it: `/` of integers, and `unnest`.

use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, DFSchemaRef, NullHandling, internal_err, not_impl_err};
use datafusion::error::Result;
use datafusion::execution::registry::SerializerRegistry;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{
    BinaryExpr, Expr, ExprSchemable, Extension, LogicalPlan, Operator, Projection, Unnest, UserDefinedLogicalNode,
    UserDefinedLogicalNodeCore, cast, lit,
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

/// `plan`, whose unnested series are `Series`, and its other unnested lists `Lists`.
pub fn with_series(plan: LogicalPlan) -> Result<LogicalPlan> {
    let plan = plan.transform_up_with_subqueries(|node| {
        let LogicalPlan::Unnest(unnest) = node else { return Ok(Transformed::no(node)) };
        if let Some(series) = series(&unnest)? {
            return Ok(Transformed::yes(series));
        }
        match lists(unnest) {
            Some(lists) => Ok(Transformed::yes(lists)),
            None => not_impl_err!(
                "n6k-fusion serves unnest only of one generate_series or range, of whole numbers, or of lists"
            ),
        }
    })?;
    Ok(plan.data)
}

/// Whether `expr` is a series, which as a list would be held whole.
fn series_of(expr: &Expr) -> Option<(bool, &[Expr])> {
    match expr {
        Expr::Alias(alias) => series_of(&alias.expr),
        Expr::ScalarFunction(call) if call.name() == "generate_series" => Some((true, &call.args)),
        Expr::ScalarFunction(call) if call.name() == "range" => Some((false, &call.args)),
        _ => None,
    }
}

/// Whether each column `unnest` gives is in the place of the one it is of.
fn is_in_place(unnest: &Unnest) -> bool {
    unnest.struct_type_columns.is_empty()
        && unnest.list_type_columns.iter().all(|(_, list)| list.depth == 1)
        && unnest.dependency_indices.iter().copied().eq(0..unnest.input.schema().fields().len())
}

fn series(unnest: &Unnest) -> Result<Option<LogicalPlan>> {
    let ([(at, _)], LogicalPlan::Projection(projection), true) =
        (&unnest.list_type_columns[..], &*unnest.input, is_in_place(unnest))
    else {
        return Ok(None);
    };
    let (at, mut exprs) = (*at, projection.expr.clone());
    let Some((inclusive, args)) = projection.expr.get(at).and_then(series_of) else { return Ok(None) };
    let (from, to, step) = match args {
        [to] => (lit(0_i64), to.clone(), lit(1_i64)),
        [from, to] => (from.clone(), to.clone(), lit(1_i64)),
        [from, to, step] => (from.clone(), to.clone(), step.clone()),
        _ => return Ok(None),
    };
    let of = projection.input.schema();
    let is_number = |of: DataType| of.is_integer() || of == DataType::Null;
    if ![&from, &to, &step].iter().all(|arg| arg.get_type(of).is_ok_and(is_number)) {
        return Ok(None);
    }
    let whole = |of: Expr| cast(of, DataType::Int64);
    exprs[at] = whole(from).alias(unnest.schema.field(at).name());
    exprs.push(whole(to).alias("n6k series to"));
    exprs.push(whole(step).alias("n6k series step"));
    let input = LogicalPlan::Projection(Projection::try_new(exprs, Arc::clone(&projection.input))?);
    Series::over(input, extension::Series { at, inclusive }).map(Some)
}

fn lists(unnest: Unnest) -> Option<LogicalPlan> {
    let at: Vec<usize> = unnest.list_type_columns.iter().map(|(at, _)| *at).collect();
    let LogicalPlan::Projection(projection) = &*unnest.input else { return None };
    let is_series = |at: &usize| projection.expr.get(*at).is_none_or(|expr| series_of(expr).is_some());
    if !is_in_place(&unnest) || unnest.options.null_handling != NullHandling::Drop || at.iter().any(is_series) {
        return None;
    }
    let lists =
        Lists { input: Arc::unwrap_or_clone(unnest.input), says: extension::Unnest { at }, schema: unnest.schema };
    Some(LogicalPlan::Extension(Extension { node: Arc::new(lists) }))
}

/// An `Unnest`, which a plan is written with and no plan is run with.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Lists {
    input: LogicalPlan,
    says: extension::Unnest,
    schema: DFSchemaRef,
}

impl PartialOrd for Lists {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (&self.input, &self.says).partial_cmp(&(&other.input, &other.says)).filter(|of| of.is_ne() || self == other)
    }
}

impl UserDefinedLogicalNodeCore for Lists {
    fn name(&self) -> &'static str {
        extension::UNNEST
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Unnest: {:?}", self.says.at)
    }

    fn with_exprs_and_inputs(&self, _: Vec<Expr>, mut inputs: Vec<LogicalPlan>) -> Result<Self> {
        match (inputs.pop(), inputs.is_empty()) {
            (Some(input), true) => Ok(Self { input, says: self.says.clone(), schema: Arc::clone(&self.schema) }),
            _ => internal_err!("an unnest has one input"),
        }
    }
}

/// Writes a `Series` and `Lists` in a plan.
#[derive(Debug)]
pub struct Writer;

impl SerializerRegistry for Writer {
    fn serialize_logical_plan(&self, node: &dyn UserDefinedLogicalNode) -> Result<Vec<u8>> {
        let node = node.as_any();
        if let Some(series) = node.downcast_ref::<Series>() {
            return Ok(extension::Relation::any(&series.says).value.to_vec());
        }
        match node.downcast_ref::<Lists>() {
            Some(lists) => Ok(extension::Relation::any(&lists.says).value.to_vec()),
            None => not_impl_err!("n6k-fusion writes only its own relations"),
        }
    }

    fn deserialize_logical_plan(&self, name: &str, _: &[u8]) -> Result<Arc<dyn UserDefinedLogicalNode>> {
        not_impl_err!("n6k-fusion does not read a {name} here")
    }
}
