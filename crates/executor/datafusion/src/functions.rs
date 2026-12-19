//! The functions the server runs, each by DataFusion's name and, where a DuckDB client may hand it over, DuckDB's.
//! A DuckDB client asks `HAS_FUNCTION` by DuckDB's name, and computes those the server lacks itself; the server's own
//! SQL and a client's plan may call any of them by DataFusion's.
//!
//! Operators go by DuckDB's spelling, which `undeclared` gives them too (`*`, `~~`).

use std::sync::LazyLock;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::DFSchema;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion, TreeNodeVisitor};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::expr::{AggregateFunction, ScalarFunction, WindowFunctionDefinition};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator};

use n6k_fusion_core::types::{Float, Int, Type};

const FLOATS: [Type; 2] = [Type::Float(Float::F64), Type::Float(Float::F32)];
const INTEGERS: [Type; 4] = [Type::Int(Int::I64), Type::Int(Int::I32), Type::Int(Int::I16), Type::Int(Int::I8)];

fn ordered() -> Vec<Type> {
    [&FLOATS[..], &INTEGERS, &[Type::Text, Type::Date]].concat()
}

/// What a function takes.
pub enum Args {
    /// Each of these.
    Of(Vec<Vec<Type>>),
    /// One argument, of any type.
    AnyOne,
}

impl Args {
    fn take(&self, given: &[Type]) -> bool {
        match self {
            Self::Of(each) => each.iter().any(|args| args == given),
            Self::AnyOne => given.len() == 1,
        }
    }
}

pub struct Function {
    pub datafusion: &'static str,
    /// What a DuckDB client calls it; none if DuckDB has no such function, or gives other answers.
    pub duckdb: &'static [&'static str],
    pub args: Args,
    /// It cannot fail, so it may run on rows a grant filter has yet to drop.
    pub leakproof: bool,
    /// Its arguments are cast to this first, so that it answers as DuckDB's does.
    pub cast_args: Option<DataType>,
}

fn function(datafusion: &'static str, duckdb: &'static [&'static str], args: Args, leakproof: bool) -> Function {
    Function { datafusion, duckdb, args, leakproof, cast_args: None }
}

fn pairs(types: &[Type]) -> Args {
    Args::Of(types.iter().map(|t| vec![t.clone(), t.clone()]).collect())
}

fn singles(types: &[Type]) -> Args {
    Args::Of(types.iter().map(|t| vec![t.clone()]).collect())
}

static FUNCTIONS: LazyLock<Vec<Function>> = LazyLock::new(|| {
    let operators = ["+", "-", "*"].into_iter().flat_map(|op| {
        let name: &'static [&'static str] = match op {
            "+" => &["+"],
            "-" => &["-"],
            _ => &["*"],
        };
        // Integers' raise on overflow (`checked`).
        [function(op, name, pairs(&FLOATS), true), function(op, name, pairs(&INTEGERS), false)]
    });
    let mut all: Vec<Function> = operators.collect();
    all.extend([
        // Integers' `/` differs: DuckDB's is float division.
        function("/", &["/"], pairs(&FLOATS), true),
        function("~~", &["~~"], Args::Of(vec![vec![Type::Text, Type::Text]]), false),
        function("count", &["count_star"], Args::Of(vec![vec![]]), true),
        function("count", &["count"], Args::AnyOne, true),
        function("sum", &["sum"], singles(&FLOATS), true),
        // As DuckDB's HUGEINT: DataFusion's own sum of integers wraps.
        Function {
            cast_args: Some(DataType::Decimal128(38, 0)),
            ..function("sum", &["sum"], singles(&INTEGERS), false)
        },
        function("avg", &["avg"], singles(&FLOATS), true),
        function("min", &["min"], singles(&ordered()), true),
        function("max", &["max"], singles(&ordered()), true),
        // Served with known differences, docs/differences.md.
        function("upper", &["upper"], singles(&[Type::Text]), true),
        function("lower", &["lower"], singles(&[Type::Text]), true),
        function("power", &[], pairs(&[Type::Float(Float::F64)]), false),
        function("iszero", &[], singles(&FLOATS), true),
    ]);
    all
});

pub fn functions() -> &'static [Function] {
    &FUNCTIONS
}

fn by_datafusion(name: &str, args: &[Type]) -> Option<&'static Function> {
    FUNCTIONS.iter().find(|f| f.datafusion.eq_ignore_ascii_case(name) && f.args.take(args))
}

/// For a DuckDB client, by DuckDB's name.
pub fn has_function(name: &str, args: &[Type]) -> bool {
    FUNCTIONS.iter().any(|f| f.duckdb.iter().any(|d| d.eq_ignore_ascii_case(name)) && f.args.take(args))
}

/// By DataFusion's name.
pub fn allows(name: &str, args: &[Type]) -> bool {
    by_datafusion(name, args).is_some()
}

/// The DataFusion function a DuckDB client calls by `name`, where the names differ.
pub fn datafusion_name(name: &str) -> Option<&'static str> {
    let found = FUNCTIONS.iter().find(|f| f.duckdb.iter().any(|d| d.eq_ignore_ascii_case(name)))?;
    (!found.datafusion.eq_ignore_ascii_case(name)).then_some(found.datafusion)
}

/// Each call a DuckDB client may ask for, as `(name, argument types)`. One of any type is asked as BIGINT.
pub fn calls() -> Vec<(&'static str, Vec<Type>)> {
    let mut all = Vec::new();
    for f in FUNCTIONS.iter() {
        let each = match &f.args {
            Args::Of(each) => each.clone(),
            Args::AnyOne => vec![vec![Type::Int(Int::I64)]],
        };
        for name in f.duckdb {
            all.extend(each.iter().map(|args| (*name, args.clone())));
        }
    }
    all
}

fn types_of(args: &[Expr], schema: &DFSchema) -> Option<Vec<Type>> {
    args.iter().map(|a| Type::try_from(a.to_field(schema).ok()?.1.as_ref()).ok()).collect()
}

/// `plan` with each call whose arguments are to be cast first, cast: run as the list says it runs.
pub fn as_listed(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| {
        let mut schema = DFSchema::empty();
        for input in node.inputs() {
            schema.merge(input.schema());
        }
        let names = NamePreserver::new(&node);
        let node = node.map_expressions(|expr| {
            let saved = names.save(&expr);
            let cast = expr.transform_up(|e| cast_args(e, &schema))?;
            Ok(cast.update_data(|e| saved.restore(e)))
        })?;
        if node.transformed { node.data.recompute_schema().map(Transformed::yes) } else { Ok(node) }
    })
    .map(|t| t.data)
}

fn cast_args(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let (name, args) = match &expr {
        Expr::ScalarFunction(ScalarFunction { func, args }) => (func.name(), args),
        Expr::AggregateFunction(AggregateFunction { func, params }) => (func.name(), &params.args),
        _ => return Ok(Transformed::no(expr)),
    };
    let Some(to) = types_of(args, schema).and_then(|types| by_datafusion(name, &types)?.cast_args.clone()) else {
        return Ok(Transformed::no(expr));
    };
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
        assert!(has("sum", &["BIGINT"]));
        assert!(!has("iszero", &["DOUBLE"]));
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
