//! What DataFusion plans otherwise than DuckDB, or not at all: joins it has no names for, and what is refused.

use std::ops::ControlFlow;

use datafusion::common::config::Dialect;
use datafusion::common::{JoinType, not_impl_err, plan_datafusion_err, plan_err};
use datafusion::error::Result;
use datafusion::logical_expr::expr_rewriter::normalize_col_with_schemas_and_ambiguity_check;
use datafusion::logical_expr::planner::{PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning};
use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder};
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    self, BinaryOperator, Join, JoinConstraint, JoinOperator, Select, SelectFlavor, TableFactor, TableWithJoins,
    VisitMut, VisitorMut,
};
use n6k_fusion_crossing::error::LinkError;
use n6k_fusion_scan::{AsOf, Does, Own, Sample};

use crate::arithmetic;
use crate::syntax::{nested, sampled};

/// Renames the joins of `statement` as DataFusion has them. Whether one is a `POSITIONAL JOIN`.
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
            TableFactor::NestedJoin { table_with_joins, .. } if !is_ours(table_with_joins) => {
                self.joins(table_with_joins)
            }
            // Those that `joins` has made come here too.
            TableFactor::NestedJoin { table_with_joins, .. } => {
                let join = &table_with_joins.joins[0];
                self.is_positional |= matches!(join.join_operator, JoinOperator::OuterApply) && sampled(join).is_none();
                ControlFlow::Continue(())
            }
            _ => ControlFlow::Continue(()),
        }
    }

    fn pre_visit_expr(&mut self, expr: &mut ast::Expr) -> ControlFlow<LinkError> {
        arithmetic::rewrite(expr);
        match expr {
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

/// Whether it is one of those that `syntax` marks, and `Marked` plans.
fn is_marked(join: &Join) -> bool {
    join.global || matches!(join.join_operator, JoinOperator::OuterApply)
}

/// Whether it is of one marked join and nothing else.
fn is_ours(of: &TableWithJoins) -> bool {
    matches!(&of.joins[..], [join] if is_marked(join))
}

impl Rewriter {
    /// Each marked join becomes a nested join of nothing else, whose first side is all that is left of it.
    fn joins(&mut self, of: &mut TableWithJoins) -> ControlFlow<LinkError> {
        for join in &mut of.joins {
            let operator = &mut join.join_operator;
            match operator {
                JoinOperator::Semi(on) => *operator = JoinOperator::LeftSemi(on.clone()),
                JoinOperator::Anti(on) => *operator = JoinOperator::LeftAnti(on.clone()),
                _ => {}
            }
        }
        while let Some(at) = of.joins.iter().position(is_marked) {
            let rest = of.joins.split_off(at + 1);
            let joins = of.joins.split_off(at);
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

/// Plans the joins that `rewrite` leaves marked, as the protocol's own.
#[derive(Debug)]
pub struct Marked;

impl RelationPlanner for Marked {
    fn plan_relation(
        &self,
        relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> Result<RelationPlanning> {
        let (of, alias) = match relation {
            TableFactor::NestedJoin { table_with_joins, alias } if is_ours(&table_with_joins) => {
                (*table_with_joins, alias)
            }
            other => return Ok(RelationPlanning::Original(Box::new(other))),
        };
        let TableWithJoins { relation, mut joins } = of;
        let join = joins.remove(0);
        let left = context.plan(relation)?;
        let plan = if let Some(sample) = sampled(&join) {
            let sample = serde_json::from_str(sample).map_err(|e| plan_datafusion_err!("{e}"))?;
            Own::over(Does::Sample(Sample::read(&sample)?), vec![left], Vec::new())?
        } else {
            if matches!(
                join.relation,
                TableFactor::Derived { lateral: true, .. } | TableFactor::Function { lateral: true, .. }
            ) {
                return not_impl_err!("n6k-fusion does not serve such a join of a LATERAL");
            }
            let right = context.plan(join.relation)?;
            match join.join_operator {
                JoinOperator::OuterApply => Own::over(Does::Positional, vec![left, right], Vec::new())?,
                operator => as_of(operator, left, right, context)?,
            }
        };
        Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(plan, alias))))
    }
}

fn as_of(
    operator: JoinOperator,
    left: LogicalPlan,
    right: LogicalPlan,
    context: &mut dyn RelationPlannerContext,
) -> Result<LogicalPlan> {
    let (kind, on) = match operator {
        JoinOperator::Join(on) | JoinOperator::Inner(on) => (JoinType::Inner, on),
        JoinOperator::Left(on) | JoinOperator::LeftOuter(on) => (JoinType::Left, on),
        JoinOperator::Right(on) | JoinOperator::RightOuter(on) => (JoinType::Right, on),
        JoinOperator::FullOuter(on) => (JoinType::Full, on),
        JoinOperator::LeftSemi(on) => (JoinType::LeftSemi, on),
        JoinOperator::LeftAnti(on) => (JoinType::LeftAnti, on),
        _ => return not_impl_err!("n6k-fusion does not serve this ASOF JOIN"),
    };
    let JoinConstraint::On(on) = on else { return plan_err!("an ASOF JOIN needs an ON or a USING") };
    let both = left.schema().join(right.schema())?;
    let on = context.sql_to_expr(on, &both)?;
    let on = normalize_col_with_schemas_and_ambiguity_check(on, &[&[left.schema(), right.schema()]], &[])?;
    let (join, exprs) = AsOf::read(kind, on.clone(), left.schema(), right.schema())?;
    // Which is nearest is not told apart where only whether there is one is asked.
    if matches!(kind, JoinType::LeftSemi | JoinType::LeftAnti) {
        return LogicalPlanBuilder::from(left).join_on(right, kind, [on])?.build();
    }
    Own::over(Does::AsOf(join), vec![left, right], exprs)
}
