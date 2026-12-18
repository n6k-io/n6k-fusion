//! `HAS_FUNCTION`: which DuckDB calls DataFusion may answer, a few of them differently
//! (docs/differences.md). The client pushes a call to the server only on a yes, so a no keeps it on the
//! client and costs only pushdown.
//!
//! Names are DuckDB's spelling (`*`, `~~`, `count_star`).

use datafusion::arrow::datatypes::Field;
use datafusion::common::DFSchema;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion, TreeNodeVisitor};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::expr::WindowFunctionDefinition;
use datafusion::logical_expr::{BinaryExpr, Expr, ExprSchemable, Operator};

use crate::types::{Float, Int, Type};

const FLOATS: [Type; 2] = [Type::Float(Float::F64), Type::Float(Float::F32)];
const INTEGERS: [Type; 4] = [Type::Int(Int::I64), Type::Int(Int::I32), Type::Int(Int::I16), Type::Int(Int::I8)];

fn ordered() -> Vec<Type> {
    [&FLOATS[..], &INTEGERS, &[Type::Text, Type::Date]].concat()
}

pub fn has_function(name: &str, args: &[Type]) -> bool {
    let same = |of: &[Type]| matches!(args, [x, y] if x == y && of.contains(x));
    match name.to_ascii_lowercase().as_str() {
        // Integers' `/` differs: DuckDB's is float division. The rest raise on overflow (`checked`).
        "+" | "-" | "*" => same(&FLOATS) || same(&INTEGERS),
        "/" => same(&FLOATS),
        "count_star" => args.is_empty(),
        "count" => args.len() == 1,
        // DuckDB sums integers into HUGEINT; DataFusion into BIGINT.
        "sum" | "avg" => matches!(args, [x] if FLOATS.contains(x)),
        "min" | "max" => matches!(args, [x] if ordered().contains(x)),
        // Served with known differences, docs/differences.md.
        "upper" | "lower" => args == [Type::Text],
        "~~" => args == [Type::Text, Type::Text],
        // `!~~` (NOT LIKE): DataFusion's Substrait consumer has no `not_like`.
        _ => false,
    }
}

/// Each call `has_function` knows, as `(name, argument types)`. `count`, which takes any type, is here once.
pub fn calls() -> Vec<(&'static str, Vec<Type>)> {
    let pairs = |names: &[&'static str], types: &[Type]| -> Vec<_> {
        names.iter().flat_map(|name| types.iter().map(|t| (*name, vec![t.clone(), t.clone()]))).collect()
    };
    let singles = |names: &[&'static str], types: &[Type]| -> Vec<_> {
        names.iter().flat_map(|name| types.iter().map(|t| (*name, vec![t.clone()]))).collect()
    };
    [
        pairs(&["+", "-", "*", "/"], &FLOATS),
        pairs(&["+", "-", "*"], &INTEGERS),
        pairs(&["~~"], &[Type::Text]),
        vec![("count_star", vec![])],
        singles(&["count"], &[Type::Int(Int::I64)]),
        singles(&["sum", "avg"], &FLOATS),
        singles(&["min", "max"], &ordered()),
        singles(&["upper", "lower"], &[Type::Text]),
    ]
    .concat()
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
        if crate::types::cast_call(expr).is_some() {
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
            Expr::Like(like) if like.escape_char.is_none() => {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn has(name: &str, args: &[&str]) -> bool {
        has_function(name, &args.iter().map(|s| s.parse().unwrap()).collect::<Vec<_>>())
    }

    #[test]
    fn answers() {
        assert!(has("*", &["DOUBLE", "DOUBLE"]));
        assert!(has("+", &["BIGINT", "BIGINT"]));
        assert!(!has("+", &["BIGINT", "INTEGER"]));
        assert!(!has("*", &["DOUBLE", "INTEGER"]));
        assert!(!has("/", &["INTEGER", "INTEGER"]));
        assert!(has("Upper", &["VARCHAR"]));
        assert!(!has("!~~", &["VARCHAR", "VARCHAR"]));
        assert!(has("MIN", &["VARCHAR"]));
        assert!(!has("sum", &["BIGINT"]));
        assert!(has("count_star", &[]));
        assert!(!has("count_star", &["INTEGER"]));
    }

    #[test]
    fn knows_every_call_it_lists() {
        for (name, args) in calls() {
            assert!(has_function(name, &args), "{name}({args:?})");
        }
    }
}
