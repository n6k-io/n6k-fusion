//! What DataFusion plans otherwise than DuckDB, or not at all: joins it has no names for, and what is refused.

use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::Dialect;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, JoinConstraint, JoinType, not_impl_err};
use datafusion::error::Result;
use datafusion::functions::expr_fn::coalesce;
use datafusion::functions_window::expr_fn::row_number;
use datafusion::logical_expr::planner::{PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning};
use datafusion::logical_expr::{
    Expr, ExprFunctionExt, Filter, Limit, LogicalPlan, LogicalPlanBuilder, Projection, Sort, SortExpr, SubqueryAlias,
    cast, lit,
};
use datafusion::scalar::ScalarValue;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    self, BinaryOperator, Join, JoinOperator, Select, SelectFlavor, TableFactor, TableWithJoins, VisitMut, VisitorMut,
};
use n6k_fusion_crossing::error::LinkError;

/// Renames the joins of `statement` as DataFusion has them. Whether one is a `POSITIONAL JOIN`, whose sides are then
/// those of a nested join that `Positional` plans.
pub fn rewrite(statement: &mut Statement, dialect: Dialect) -> Result<bool, LinkError> {
    let Statement::Statement(inner) = statement else { return Ok(false) };
    let mut rewriter = Rewriter { dialect, is_positional: false };
    match inner.visit(&mut rewriter) {
        ControlFlow::Break(error) => Err(error),
        ControlFlow::Continue(()) => Ok(rewriter.is_positional),
    }
}

struct Rewriter {
    dialect: Dialect,
    is_positional: bool,
}

fn refused(what: &str) -> ControlFlow<LinkError> {
    ControlFlow::Break(LinkError::not_implemented(format!("n6k-fusion does not serve {what}")))
}

impl VisitorMut for Rewriter {
    type Break = LinkError;

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<LinkError> {
        if select.flavor == SelectFlavor::FromFirstNoSelect {
            return refused("FROM without a SELECT");
        }
        select.from.iter_mut().try_for_each(|from| self.joins(from))
    }

    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<LinkError> {
        match factor {
            TableFactor::NestedJoin { table_with_joins, .. } if !is_positional(table_with_joins) => {
                self.joins(table_with_joins)
            }
            TableFactor::NestedJoin { .. } => {
                self.is_positional = true;
                ControlFlow::Continue(())
            }
            _ => ControlFlow::Continue(()),
        }
    }

    fn pre_visit_expr(&mut self, expr: &mut ast::Expr) -> ControlFlow<LinkError> {
        match expr {
            ast::Expr::BinaryOp { op: BinaryOperator::BitwiseXor, .. } if self.dialect == Dialect::DuckDB => {
                refused("the operator ^: use power(a, b)")
            }
            // DuckDB's bind alike and to the left, the parser's do not.
            ast::Expr::BinaryOp { op, right, .. }
                if self.dialect == Dialect::DuckDB
                    && is_bitwise(op)
                    && matches!(&**right, ast::Expr::BinaryOp { op, .. } if is_bitwise(op)) =>
            {
                refused("&, |, << and >> beside each other without parentheses")
            }
            _ => ControlFlow::Continue(()),
        }
    }
}

fn is_bitwise(op: &BinaryOperator) -> bool {
    use BinaryOperator::{BitwiseAnd, BitwiseOr, PGBitwiseShiftLeft, PGBitwiseShiftRight};
    matches!(op, BitwiseAnd | BitwiseOr | PGBitwiseShiftLeft | PGBitwiseShiftRight)
}

fn is_marked(join: &Join) -> bool {
    matches!(join.join_operator, JoinOperator::OuterApply)
}

fn is_positional(of: &TableWithJoins) -> bool {
    !of.joins.is_empty() && of.joins.iter().all(is_marked)
}

fn nested(of: TableWithJoins) -> TableFactor {
    TableFactor::NestedJoin { table_with_joins: Box::new(of), alias: None }
}

impl Rewriter {
    /// Each run of positional joins becomes a nested join of nothing else, whose first side is all that is left of it.
    fn joins(&mut self, of: &mut TableWithJoins) -> ControlFlow<LinkError> {
        for join in &mut of.joins {
            let operator = &mut join.join_operator;
            match operator {
                JoinOperator::Semi(on) => *operator = JoinOperator::LeftSemi(on.clone()),
                JoinOperator::Anti(on) => *operator = JoinOperator::LeftAnti(on.clone()),
                _ => {}
            }
        }
        while let Some(start) = of.joins.iter().position(is_marked) {
            self.is_positional = true;
            let length = of.joins[start..].iter().take_while(|join| is_marked(join)).count();
            let rest = of.joins.split_off(start + length);
            let joins = of.joins.split_off(start);
            let before = std::mem::take(&mut of.joins);
            let taken = TableFactor::TableFunction { expr: ast::Expr::Identifier(ast::Ident::new("")), alias: None };
            let mut relation = std::mem::replace(&mut of.relation, taken);
            if !before.is_empty() {
                relation = nested(TableWithJoins { relation, joins: before });
            }
            *of = TableWithJoins { relation: nested(TableWithJoins { relation, joins }), joins: rest };
        }
        ControlFlow::Continue(())
    }
}

/// `plan`, whose semi and anti joins with USING have ON, as Substrait does: neither gives a column of its other side.
pub fn without_using(plan: LogicalPlan) -> Result<LogicalPlan> {
    let plan = plan.transform_down_with_subqueries(|plan| {
        Ok(match plan {
            LogicalPlan::Join(mut join)
                if join.join_constraint == JoinConstraint::Using
                    && matches!(join.join_type, JoinType::LeftSemi | JoinType::LeftAnti) =>
            {
                join.join_constraint = JoinConstraint::On;
                Transformed::yes(LogicalPlan::Join(join))
            }
            plan => Transformed::no(plan),
        })
    })?;
    Ok(plan.data)
}

/// Plans a `POSITIONAL JOIN`, as `rewrite` leaves it.
#[derive(Debug)]
pub struct Positional;

const NUMBER: &str = "n6k position";
const OTHER: &str = "n6k other position";

impl RelationPlanner for Positional {
    fn plan_relation(
        &self,
        relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> Result<RelationPlanning> {
        let (sides, alias) = match relation {
            TableFactor::NestedJoin { table_with_joins, alias } if is_positional(&table_with_joins) => {
                (*table_with_joins, alias)
            }
            other => return Ok(RelationPlanning::Original(Box::new(other))),
        };
        let first = side(sides.relation, NUMBER, context)?;
        let joined = sides.joins.into_iter().try_fold(first, |left, join| {
            let right = side(join.relation, OTHER, context)?;
            let columns = [columns_but_last(&left), columns_but_last(&right)].concat();
            let on = Expr::from(last(&left)).eq(last(&right).into());
            let number = coalesce(vec![last(&left).into(), last(&right).into()]).alias(NUMBER);
            LogicalPlanBuilder::from(left)
                .join_on(right, JoinType::Full, [on])?
                .project(columns.into_iter().chain([number]))?
                .build()
        })?;
        let columns = columns_but_last(&joined);
        let number = Expr::from(last(&joined)).sort(true, false);
        let plan = LogicalPlanBuilder::from(joined).sort([number])?.project(columns)?.build()?;
        Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(plan, alias))))
    }
}

/// `relation`, and last the position of each of its rows, as `name`.
fn side(relation: TableFactor, name: &str, context: &mut dyn RelationPlannerContext) -> Result<LogicalPlan> {
    let lateral = match &relation {
        TableFactor::Derived { lateral, .. } | TableFactor::Function { lateral, .. } => *lateral,
        _ => false,
    };
    if lateral {
        return not_impl_err!("n6k-fusion does not serve a POSITIONAL JOIN of a LATERAL");
    }
    let plan = context.plan(relation)?;
    let numbered = if gives_one_row(&plan) {
        let columns = plan.schema().columns().into_iter().map(Expr::Column);
        Some(LogicalPlanBuilder::from(plan.clone()).project(columns.chain([lit(1_i64).alias(NUMBER)]))?.build()?)
    } else {
        numbered(&plan)?
    };
    let Some(numbered) = numbered else {
        return not_impl_err!(
            "n6k-fusion serves a POSITIONAL JOIN only of what has an order: give each side an ORDER BY"
        );
    };
    let number = cast(last(&numbered).into(), DataType::Int64).alias(name);
    let columns = columns_but_last(&numbered).into_iter().chain([number]);
    LogicalPlanBuilder::from(numbered).project(columns)?.build()
}

fn last(of: &LogicalPlan) -> Column {
    let schema = of.schema();
    Column::from(schema.qualified_field(schema.fields().len() - 1))
}

fn columns_but_last(of: &LogicalPlan) -> Vec<Expr> {
    let mut columns: Vec<Expr> = of.schema().columns().into_iter().map(Expr::Column).collect();
    columns.pop();
    columns
}

/// Whether it gives no more than one. `max_rows` says so of a FULL JOIN that gives two.
fn gives_one_row(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Aggregate(aggregate) => aggregate.group_expr.is_empty(),
        LogicalPlan::Limit(limit) => {
            let fetch = limit.fetch.as_deref();
            matches!(fetch, Some(Expr::Literal(ScalarValue::Int64(Some(0 | 1)), _))) || gives_one_row(&limit.input)
        }
        LogicalPlan::Values(values) => values.values.len() <= 1,
        LogicalPlan::EmptyRelation(_) => true,
        LogicalPlan::Projection(Projection { input, .. })
        | LogicalPlan::SubqueryAlias(SubqueryAlias { input, .. })
        | LogicalPlan::Filter(Filter { input, .. })
        | LogicalPlan::Sort(Sort { input, .. }) => gives_one_row(input),
        _ => false,
    }
}

/// `plan`, and last the position of each of its rows, if it has an order.
fn numbered(plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
    Ok(Some(match plan {
        LogicalPlan::Sort(Sort { expr, input, fetch: None }) => {
            number(LogicalPlan::clone(input), expr.clone(), NUMBER)?
        }
        LogicalPlan::Projection(Projection { expr, input, .. }) => {
            let Some(input) = numbered(input)? else { return Ok(None) };
            let number = Expr::from(last(&input));
            LogicalPlanBuilder::from(input).project(expr.iter().cloned().chain([number]))?.build()?
        }
        LogicalPlan::SubqueryAlias(SubqueryAlias { input, alias, .. }) => {
            let Some(input) = numbered(input)? else { return Ok(None) };
            LogicalPlanBuilder::from(input).alias(alias.clone())?.build()?
        }
        LogicalPlan::Filter(Filter { predicate, input, .. }) => {
            let Some(input) = numbered(input)? else { return Ok(None) };
            renumbered(LogicalPlanBuilder::from(input).filter(predicate.clone())?.build()?)?
        }
        LogicalPlan::Limit(Limit { skip, fetch, input }) => {
            let Some(input) = numbered(input)? else { return Ok(None) };
            let order = Expr::from(last(&input)).sort(true, false);
            let sorted = Arc::new(LogicalPlanBuilder::from(input).sort([order])?.build()?);
            renumbered(LogicalPlan::Limit(Limit { skip: skip.clone(), fetch: fetch.clone(), input: sorted }))?
        }
        _ => return Ok(None),
    }))
}

fn number(plan: LogicalPlan, order: Vec<SortExpr>, name: &str) -> Result<LogicalPlan> {
    let number = row_number().order_by(order).build()?.alias(name);
    LogicalPlanBuilder::from(plan).window([number])?.build()
}

/// `plan`, whose positions, which come last, have gaps.
fn renumbered(plan: LogicalPlan) -> Result<LogicalPlan> {
    let columns = columns_but_last(&plan);
    let order = Expr::from(last(&plan)).sort(true, false);
    let plan = number(plan, vec![order], OTHER)?;
    let number = Expr::from(last(&plan)).alias(NUMBER);
    LogicalPlanBuilder::from(plan).project(columns.into_iter().chain([number]))?.build()
}
