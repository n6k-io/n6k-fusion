//! Walks plans for the calls in them: which the server's list (`n6k_fusion_core::functions`) lacks, and running those
//! the list says run otherwise as it says.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::Field;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion, TreeNodeVisitor};
use datafusion::common::{Column, DFSchema};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::expr::{AggregateFunction, ScalarFunction, WindowFunctionDefinition};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator, Projection};

use n6k_fusion_core::functions::listed;
use n6k_fusion_core::types::Type;

fn types_of(args: &[Expr], schema: &DFSchema) -> Option<Vec<Type>> {
    args.iter().map(|a| Type::try_from(a.to_field(schema).ok()?.1.as_ref()).ok()).collect()
}

/// `plan` with each call whose arguments are to be cast first, cast, and each aggregate whose answer is to be cast,
/// cast after: run as the list says it runs.
pub fn as_listed(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| {
        let mut schema = DFSchema::empty();
        for input in node.inputs() {
            schema.merge(input.schema());
        }
        let names = NamePreserver::new(&node);
        let mut returned = HashMap::new();
        let node = node.map_expressions(|expr| {
            let saved = names.save(&expr);
            let mut returns = None;
            let cast = expr.transform_up(|e| cast_args(e, &schema, &mut returns))?;
            let cast = cast.update_data(|e| saved.restore(e));
            if let Some(of) = returns.filter(|_| matches!(cast.data.clone().unalias(), Expr::AggregateFunction(_))) {
                returned.insert(cast.data.schema_name().to_string(), of);
            }
            Ok(cast)
        })?;
        if !node.transformed {
            return Ok(node);
        }
        let node = node.data.recompute_schema()?;
        if returned.is_empty() {
            return Ok(Transformed::yes(node));
        }
        let columns = node.schema().iter().map(|(qualifier, field)| {
            let column = Expr::Column(Column::new(qualifier.cloned(), field.name()));
            let Some(to) = returned.get(field.name()) else { return Ok(column) };
            let from = Type::try_from(field.as_ref()).map_err(|e| DataFusionError::Plan(e.to_string()))?;
            Ok(to.cast(&from, column).alias_qualified(qualifier.cloned(), field.name()))
        });
        let columns = columns.collect::<Result<Vec<_>>>()?;
        Projection::try_new(columns, Arc::new(node)).map(|p| Transformed::yes(LogicalPlan::Projection(p)))
    })
    .map(|t| t.data)
}

/// `returns`: what the list says the call's answer is cast to, of the last call cast.
fn cast_args(expr: Expr, schema: &DFSchema, returns: &mut Option<Type>) -> Result<Transformed<Expr>> {
    let (name, args) = match &expr {
        Expr::ScalarFunction(ScalarFunction { func, args }) => (func.name(), args),
        Expr::AggregateFunction(AggregateFunction { func, params }) => (func.name(), &params.args),
        _ => return Ok(Transformed::no(expr)),
    };
    let Some(function) = types_of(args, schema).and_then(|types| listed(name, &types)) else {
        return Ok(Transformed::no(expr));
    };
    let Some(to) = function.cast_args.clone() else {
        return Ok(Transformed::no(expr));
    };
    *returns = function.returns.clone();
    let cast = |args: Vec<Expr>| args.into_iter().map(|a| a.cast_to(&to, schema)).collect::<Result<Vec<_>>>();
    Ok(Transformed::yes(match expr {
        Expr::ScalarFunction(mut call) => {
            call.args = cast(call.args)?;
            Expr::ScalarFunction(call)
        }
        Expr::AggregateFunction(mut call) => {
            call.params.args = cast(call.params.args)?;
            Expr::AggregateFunction(call)
        }
        other => other,
    }))
}

/// The client sends these without asking.
const WINDOWS: &[&str] = &[
    "row_number",
    "rank",
    "dense_rank",
    "percent_rank",
    "cume_dist",
    "ntile",
    "first_value",
    "last_value",
    "nth_value",
    "lead",
    "lag",
];

/// The name of a type, whether it is supported or not.
fn sql_type(field: &Field) -> String {
    Type::try_from(field).map_or_else(|_| field.data_type().to_string(), |of| of.to_string())
}

struct Undeclared<'a, F> {
    schema: &'a DFSchema,
    has: F,
    found: Option<String>,
}

impl<F: Fn(&str, &[Type]) -> bool> Undeclared<'_, F> {
    /// The call `expr` is, if `has` does not know it.
    fn call(&self, expr: &Expr) -> Result<Option<String>> {
        if n6k_fusion_core::types::cast_call(expr).is_some() {
            return Ok(None);
        }
        let (name, args): (&str, Vec<&Expr>) = match expr {
            Expr::Alias(_)
            | Expr::Column(_)
            | Expr::OuterReferenceColumn(..)
            | Expr::Literal(..)
            | Expr::Not(_)
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::Case(_)
            | Expr::Cast(_)
            | Expr::TryCast(_)
            | Expr::InList(_)
            | Expr::InSubquery(_)
            | Expr::Exists(_)
            | Expr::ScalarSubquery(_)
            | Expr::SetComparison(_)
            | Expr::GroupingSet(_) => return Ok(None),
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                let name = match op {
                    Operator::And
                    | Operator::Or
                    | Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom => return Ok(None),
                    Operator::Plus => "+",
                    Operator::Minus => "-",
                    Operator::Multiply => "*",
                    Operator::Divide => "/",
                    other => return Ok(Some(other.to_string())),
                };
                (name, vec![left, right])
            }
            Expr::Like(like) => {
                let name = match (like.negated, like.case_insensitive) {
                    (false, false) => "~~",
                    (true, false) => "!~~",
                    (false, true) => "~~*",
                    (true, true) => "!~~*",
                };
                (name, vec![&like.expr, &like.pattern])
            }
            Expr::ScalarFunction(call) if call.name() == "coalesce" => return Ok(None),
            Expr::ScalarFunction(call) => (call.name(), call.args.iter().collect()),
            Expr::AggregateFunction(call) => (call.func.name(), call.params.args.iter().collect()),
            Expr::WindowFunction(call) => match &call.fun {
                WindowFunctionDefinition::WindowUDF(function) if WINDOWS.contains(&function.name()) => return Ok(None),
                function => (function.name(), call.params.args.iter().collect()),
            },
            other => return Ok(Some(other.variant_name().to_owned())),
        };
        let args = args.iter().map(|a| Ok(a.to_field(self.schema)?.1)).collect::<Result<Vec<_>>>()?;
        let types = args.iter().map(|a| Type::try_from(a.as_ref())).collect::<Result<Vec<_>, _>>();
        let known = types.is_ok_and(|types| (self.has)(name, &types));
        Ok((!known).then(|| format!("{name}({})", args.iter().map(|a| sql_type(a)).collect::<Vec<_>>().join(", "))))
    }
}

impl<'n, F: Fn(&str, &[Type]) -> bool> TreeNodeVisitor<'n> for Undeclared<'_, F> {
    type Node = Expr;

    fn f_up(&mut self, expr: &'n Expr) -> Result<TreeNodeRecursion, DataFusionError> {
        self.found = self.call(expr)?;
        Ok(if self.found.is_some() { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    }
}

/// The innermost call in `expr`, over `schema`, that is neither one the client sends without asking nor one `has`
/// says yes to.
pub fn undeclared(expr: &Expr, schema: &DFSchema, has: impl Fn(&str, &[Type]) -> bool) -> Result<Option<String>> {
    let mut visitor = Undeclared { schema, has, found: None };
    expr.visit(&mut visitor)?;
    Ok(visitor.found)
}
