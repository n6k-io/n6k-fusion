//! Walks plans for the calls in them: which the server's list (`n6k_fusion_common::functions`) lacks, and running those
//! the list says run otherwise as it says.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};

use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion, TreeNodeVisitor};
use datafusion::common::{Column, DFSchema};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SessionStateDefaults;
use datafusion::logical_expr::expr::{AggregateFunction, ScalarFunction, WindowFunctionDefinition};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator, Projection, col};

use n6k_fusion_common::functions::{WINDOWS, has_substrait, listed};
use n6k_fusion_common::typing::options::bare;

use crate::as_duckdb;
use crate::types::{InExpr, Type, cast_call, is_rounded};
use crate::unnest;

/// These tell of the server.
const BLOCKED: [&str; 3] = ["input_file_name", "file_row_index", "version"];

/// As `datafusion_substrait` names what is no function in DataFusion.
const EXPRESSIONS: [&str; 23] = [
    "between",
    "bitwise_and",
    "bitwise_or",
    "bitwise_shift_left",
    "bitwise_shift_right",
    "bitwise_xor",
    "ilike",
    "is_false",
    "is_not_false",
    "is_not_true",
    "is_not_unknown",
    "is_true",
    "is_unknown",
    "logb",
    "mod",
    "modulus",
    "negate",
    "negative",
    "regex_imatch",
    "regex_match",
    "regex_not_imatch",
    "regex_not_match",
    "str_concat",
];

static NAMES: LazyLock<HashSet<String>> = LazyLock::new(|| {
    let scalars = SessionStateDefaults::default_scalar_functions();
    let aggregates = SessionStateDefaults::default_aggregate_functions();
    let windows = SessionStateDefaults::default_window_functions();
    let scalars = scalars.iter().map(|of| (of.name(), of.aliases()));
    let aggregates = aggregates.iter().map(|of| (of.name(), of.aliases()));
    let windows = windows.iter().map(|of| (of.name(), of.aliases()));
    let all = scalars.chain(aggregates).chain(windows).filter(|(name, _)| !BLOCKED.contains(name));
    all.flat_map(|(name, aliases)| std::iter::once(name.to_owned()).chain(aliases.iter().cloned())).collect()
});

/// By Substrait's name, bare or compound: whether it runs here.
pub fn has(name: &str) -> bool {
    let name = bare(name).to_ascii_lowercase();
    has_substrait(&name)
        || EXPRESSIONS.contains(&&*name)
        || NAMES.contains(&name)
        || as_duckdb::has(&name)
        || name == unnest::NAME
}

/// By DataFusion's name. `/` of others than those listed is not DuckDB's, which is of fractions.
pub fn allows(name: &str, types: &[Type]) -> bool {
    !BLOCKED.contains(&name) && name != unnest::NAME && (name != "/" || listed(name, types).is_some())
}

/// DuckDB's of these names are other functions, take other arguments or fail on other values.
const UNLIKE_DUCKDB: [&str; 9] =
    ["cast_to_type", "decode", "overlay", "pow", "row", "sha256", "string_to_array", "timezone", "to_timestamp"];

/// Whether what a DuckDB client calls `name`, which `functions` does not list, runs here of arguments of `types`.
pub fn runs_for_duckdb(name: &str, types: &[Type]) -> bool {
    if !NAMES.contains(name) || UNLIKE_DUCKDB.contains(&name) {
        return false;
    }
    let fields: Vec<Field> = types.iter().enumerate().map(|(at, of)| of.field(&format!("c{at}"), true)).collect();
    let Ok(schema) = DFSchema::try_from(Schema::new(fields)) else { return false };
    let args = || (0..types.len()).map(|at| col(format!("c{at}"))).collect::<Vec<_>>();
    let is = |own: &str, aliases: &[String]| own == name || aliases.iter().any(|alias| alias == name);
    let scalars = SessionStateDefaults::default_scalar_functions();
    let scalar = scalars.into_iter().find(|of| is(of.name(), of.aliases()));
    let aggregates = SessionStateDefaults::default_aggregate_functions();
    let aggregate = aggregates.into_iter().find(|of| is(of.name(), of.aliases()));
    let calls = [
        scalar.map(|of| Expr::ScalarFunction(ScalarFunction::new_udf(of, args()))),
        aggregate
            .map(|of| Expr::AggregateFunction(AggregateFunction::new_udf(of, args(), false, None, Vec::new(), None))),
    ];
    let runs = |call: Expr| call.to_field(&schema).is_ok_and(|(_, field)| Type::try_from(field.as_ref()).is_ok());
    calls.into_iter().flatten().any(runs)
}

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
        if cast_call(expr).is_some() || is_rounded(expr) {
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
            | Expr::GroupingSet(_)
            | Expr::Between(_)
            | Expr::Negative(_)
            | Expr::IsTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsUnknown(_)
            | Expr::IsNotTrue(_)
            | Expr::IsNotFalse(_)
            | Expr::IsNotUnknown(_) => return Ok(None),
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
                    Operator::Modulo => "%",
                    Operator::StringConcat => "||",
                    Operator::RegexMatch => "~",
                    Operator::RegexIMatch => "~*",
                    Operator::RegexNotMatch => "!~",
                    Operator::RegexNotIMatch => "!~*",
                    Operator::BitwiseAnd => "&",
                    Operator::BitwiseOr => "|",
                    Operator::BitwiseXor => "BIT_XOR",
                    Operator::BitwiseShiftLeft => "<<",
                    Operator::BitwiseShiftRight => ">>",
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
