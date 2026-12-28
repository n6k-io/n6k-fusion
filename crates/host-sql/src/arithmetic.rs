//! What DuckDB computes otherwise than DataFusion plans it: `/` of integers, `//`, `^`, and `unnest`.

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, NullHandling, not_impl_err};
use datafusion::error::Result;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator, Projection, Unnest, cast, lit};
use datafusion::sql::sqlparser::ast::{self, BinaryOperator, FunctionArg, FunctionArgExpr};
use n6k_fusion_protocol::extension;
use n6k_fusion_scan::Series;

use crate::unnested::call;

/// `a ^ b` and `a // b` as DuckDB binds and computes them, which the parser binds `^` looser than `*` for.
pub fn rewrite(expr: &mut ast::Expr) {
    if let ast::Expr::BinaryOp { op, .. } = &*expr
        && binding(op).is_some()
    {
        let (mut operands, mut operators) = (Vec::new(), Vec::new());
        flatten(expr.clone(), &mut operands, &mut operators);
        if operators.contains(&BinaryOperator::BitwiseXor) {
            *expr = bound(operands, operators);
        }
    }
    if let ast::Expr::BinaryOp {
        op: BinaryOperator::DuckIntegerDivide | BinaryOperator::MyIntegerDivide,
        left,
        right,
    } = expr
    {
        *expr = call("divide_int", [left, right].map(|side| argument(ast::Expr::clone(side))).to_vec());
    }
}

/// How tightly the parser binds what it binds as tightly as `^` or tighter.
fn binding(op: &BinaryOperator) -> Option<u8> {
    use BinaryOperator::*;
    Some(match op {
        BitwiseXor | PGBitwiseShiftLeft | PGBitwiseShiftRight => 0,
        BitwiseAnd => 1,
        Plus | Minus => 2,
        Multiply | Divide | Modulo | StringConcat | DuckIntegerDivide | MyIntegerDivide => 3,
        _ => return None,
    })
}

/// The operands of `expr` from the left, and the operators between them.
fn flatten(expr: ast::Expr, operands: &mut Vec<ast::Expr>, operators: &mut Vec<BinaryOperator>) {
    match expr {
        ast::Expr::BinaryOp { left, op, right } if binding(&op).is_some() => {
            flatten(*left, operands, operators);
            operators.push(op);
            flatten(*right, operands, operators);
        }
        operand => operands.push(operand),
    }
}

fn bound(operands: Vec<ast::Expr>, operators: Vec<BinaryOperator>) -> ast::Expr {
    let mut operands = operands.into_iter();
    let mut left = vec![operands.next().expect("an operator has a left side")];
    let mut waiting: Vec<BinaryOperator> = Vec::new();
    let join = |left: &mut Vec<ast::Expr>, op| {
        let right = Box::new(left.pop().expect("an operator has a right side"));
        let before = Box::new(left.pop().expect("an operator has a left side"));
        left.push(ast::Expr::BinaryOp { left: before, op, right });
    };
    for (op, right) in operators.into_iter().zip(operands) {
        if op == BinaryOperator::BitwiseXor {
            let base = left.pop().expect("an operator has a left side");
            left.push(power(base, right));
            continue;
        }
        while let Some(before) = waiting.pop_if(|before| binding(before) >= binding(&op)) {
            join(&mut left, before);
        }
        waiting.push(op);
        left.push(right);
    }
    while let Some(before) = waiting.pop() {
        join(&mut left, before);
    }
    left.pop().expect("there is one left")
}

fn argument(of: ast::Expr) -> FunctionArg {
    FunctionArg::Unnamed(FunctionArgExpr::Expr(of))
}

/// Of fractions, whatever it is given.
fn power(base: ast::Expr, exponent: ast::Expr) -> ast::Expr {
    let fraction = |of| {
        argument(ast::Expr::Cast {
            kind: ast::CastKind::Cast,
            expr: Box::new(of),
            data_type: ast::DataType::Double(ast::ExactNumberInfo::None),
            format: None,
        })
    };
    call("power", vec![fraction(base), fraction(exponent)])
}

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
                let is_whole = |of: DataType| of.is_integer() || of.is_null();
                if !is_whole(left.get_type(&schema)?) || !is_whole(right.get_type(&schema)?) {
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

/// `plan`, whose unnested series are `Series`, and its other unnested lists calls of `unnest`.
pub fn with_series(plan: LogicalPlan) -> Result<LogicalPlan> {
    let plan = plan.transform_up_with_subqueries(|node| {
        let LogicalPlan::Unnest(unnest) = node else { return Ok(Transformed::no(node)) };
        if let Some(series) = series(&unnest)? {
            return Ok(Transformed::yes(series));
        }
        match lists(unnest)? {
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

/// The projection the protocol says an unnest as: each list in a call of `unnest`.
fn lists(unnest: Unnest) -> Result<Option<LogicalPlan>> {
    let at: Vec<usize> = unnest.list_type_columns.iter().map(|(at, _)| *at).collect();
    let LogicalPlan::Projection(projection) = &*unnest.input else { return Ok(None) };
    let is_series = |at: &usize| projection.expr.get(*at).is_none_or(|expr| series_of(expr).is_some());
    if !is_in_place(&unnest) || unnest.options.null_handling != NullHandling::Drop || at.iter().any(is_series) {
        return Ok(None);
    }
    let call = n6k_fusion_scan::unnest();
    let columns = unnest.input.schema().columns().into_iter().map(Expr::Column).enumerate();
    let columns = columns.zip(unnest.schema.iter()).map(|((place, column), (qualifier, field))| {
        if at.contains(&place) {
            call.call(vec![column]).alias_qualified(qualifier.cloned(), field.name())
        } else {
            column
        }
    });
    let columns = columns.collect();
    Projection::try_new_with_schema(columns, unnest.input, unnest.schema).map(|of| Some(LogicalPlan::Projection(of)))
}
