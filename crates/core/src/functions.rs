//! `HAS_FUNCTION`: which DuckDB calls DataFusion may answer, a few of them differently
//! (docs/differences.md). The client pushes a call to the server only on a yes, so a no keeps it on the
//! client and costs only pushdown.
//!
//! Names and argument types are DuckDB's spelling (`*`, `~~`, `count_star`; `DOUBLE`, `VARCHAR`).

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::DFSchema;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion, TreeNodeVisitor};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::expr::WindowFunctionDefinition;
use datafusion::logical_expr::{BinaryExpr, Expr, ExprSchemable, Operator};

const FLOATS: &[&str] = &["DOUBLE", "FLOAT"];
const INTEGERS: &[&str] = &["BIGINT", "INTEGER", "SMALLINT", "TINYINT"];
const ORDERED: &[&str] = &["DOUBLE", "FLOAT", "BIGINT", "INTEGER", "SMALLINT", "TINYINT", "VARCHAR", "DATE"];

pub fn has_function(name: &str, args: &[String]) -> bool {
    let name = name.to_ascii_lowercase();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let same_float = |a: &[&str]| matches!(a, [x, y] if x == y && FLOATS.contains(x));
    match name.as_str() {
        // Integers' `/` differs: DuckDB's is float division. The rest raise on overflow (`checked`).
        "+" | "-" | "*" => same_float(&args) || matches!(args[..], [x, y] if x == y && INTEGERS.contains(&x)),
        "/" => same_float(&args),
        "count_star" => args.is_empty(),
        "count" => args.len() == 1,
        // DuckDB sums integers into HUGEINT; DataFusion into BIGINT.
        "sum" | "avg" => matches!(args[..], [x] if FLOATS.contains(&x)),
        "min" | "max" => matches!(args[..], [x] if ORDERED.contains(&x)),
        // Served with known differences, docs/differences.md.
        "upper" | "lower" => args == ["VARCHAR"],
        "~~" => args == ["VARCHAR", "VARCHAR"],
        // `!~~` (NOT LIKE): DataFusion's Substrait consumer has no `not_like`.
        _ => false,
    }
}

/// Each call `has_function` knows, as `(name, argument types)`. `count`, which takes any type, is here once.
pub fn calls() -> Vec<(&'static str, Vec<&'static str>)> {
    let pairs = |names: &[&'static str], types: &[&'static str]| -> Vec<_> {
        names.iter().flat_map(|name| types.iter().map(|t| (*name, vec![*t, *t]))).collect()
    };
    let singles = |names: &[&'static str], types: &[&'static str]| -> Vec<_> {
        names.iter().flat_map(|name| types.iter().map(|t| (*name, vec![*t]))).collect()
    };
    [
        pairs(&["+", "-", "*", "/"], FLOATS),
        pairs(&["+", "-", "*"], INTEGERS),
        vec![("count_star", vec![]), ("count", vec!["BIGINT"]), ("~~", vec!["VARCHAR", "VARCHAR"])],
        singles(&["sum", "avg"], FLOATS),
        singles(&["min", "max"], ORDERED),
        singles(&["upper", "lower"], &["VARCHAR"]),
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

/// DuckDB's name for what a type is served as.
fn type_name(data_type: &DataType) -> String {
    match data_type {
        DataType::Boolean => "BOOLEAN",
        DataType::Int8 => "TINYINT",
        DataType::Int16 => "SMALLINT",
        DataType::Int32 => "INTEGER",
        DataType::Int64 => "BIGINT",
        DataType::Float32 => "FLOAT",
        DataType::Float64 => "DOUBLE",
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "VARCHAR",
        DataType::Date32 => "DATE",
        other => return other.to_string(),
    }
    .to_owned()
}

/// DuckDB's name for the type of a column a client is served.
pub fn sql_type(data_type: &DataType) -> String {
    match data_type {
        DataType::UInt8 => "UTINYINT".to_owned(),
        DataType::UInt16 => "USMALLINT".to_owned(),
        DataType::UInt32 => "UINTEGER".to_owned(),
        DataType::UInt64 => "UBIGINT".to_owned(),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => {
            "BLOB".to_owned()
        }
        DataType::Time32(_) | DataType::Time64(_) => "TIME".to_owned(),
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP WITH TIME ZONE".to_owned(),
        DataType::Timestamp(TimeUnit::Second, None) => "TIMESTAMP_S".to_owned(),
        DataType::Timestamp(TimeUnit::Millisecond, None) => "TIMESTAMP_MS".to_owned(),
        DataType::Timestamp(TimeUnit::Microsecond, None) => "TIMESTAMP".to_owned(),
        DataType::Timestamp(TimeUnit::Nanosecond, None) => "TIMESTAMP_NS".to_owned(),
        DataType::Decimal128(precision, scale) => format!("DECIMAL({precision},{scale})"),
        DataType::List(item) | DataType::LargeList(item) => format!("{}[]", sql_type(item.data_type())),
        DataType::Dictionary(_, values) => sql_type(values),
        other => type_name(other),
    }
}

struct Undeclared<'a, F> {
    schema: &'a DFSchema,
    has: F,
    found: Option<String>,
}

impl<F: Fn(&str, &[String]) -> bool> Undeclared<'_, F> {
    /// The call `expr` is, if `has` does not know it.
    fn call(&self, expr: &Expr) -> Option<String> {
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
            | Expr::GroupingSet(_) => return None,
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
                    | Operator::IsNotDistinctFrom => return None,
                    Operator::Plus => "+",
                    Operator::Minus => "-",
                    Operator::Multiply => "*",
                    Operator::Divide => "/",
                    other => return Some(other.to_string()),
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
            Expr::ScalarFunction(call) if call.name() == "coalesce" => return None,
            Expr::ScalarFunction(call) => (call.name(), call.args.iter().collect()),
            Expr::AggregateFunction(call) => (call.func.name(), call.params.args.iter().collect()),
            Expr::WindowFunction(call) => match &call.fun {
                WindowFunctionDefinition::WindowUDF(function) if WINDOWS.contains(&function.name()) => return None,
                function => (function.name(), call.params.args.iter().collect()),
            },
            other => return Some(other.variant_name().to_owned()),
        };
        let types: Result<Vec<String>> = args.iter().map(|a| Ok(type_name(&a.get_type(self.schema)?))).collect();
        match types {
            Ok(types) if (self.has)(name, &types) => None,
            Ok(types) => Some(format!("{name}({})", types.join(", "))),
            Err(_) => Some(name.to_owned()),
        }
    }
}

impl<'n, F: Fn(&str, &[String]) -> bool> TreeNodeVisitor<'n> for Undeclared<'_, F> {
    type Node = Expr;

    fn f_up(&mut self, expr: &'n Expr) -> Result<TreeNodeRecursion, DataFusionError> {
        self.found = self.call(expr);
        Ok(if self.found.is_some() { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    }
}

/// The innermost call in `expr`, over `schema`, that is neither one the client sends without asking nor one `has`
/// says yes to.
pub fn undeclared(expr: &Expr, schema: &DFSchema, has: impl Fn(&str, &[String]) -> bool) -> Result<Option<String>> {
    let mut visitor = Undeclared { schema, has, found: None };
    expr.visit(&mut visitor)?;
    Ok(visitor.found)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn has(name: &str, args: &[&str]) -> bool {
        has_function(name, &args.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>())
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
            assert!(has(name, &args), "{name}({args:?})");
        }
    }
}
