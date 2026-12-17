//! Columns of a type that is not supported. Each is held as its text, and may be read only where it is cast to that: what
//! compares, sorts or shows it as it is would take it for a text.

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, DFSchemaRef};
use datafusion::error::Result;
use datafusion::logical_expr::expr::{Exists, InSubquery, SetComparison};
use datafusion::logical_expr::{Cast, Distinct, Expr, JoinType, LogicalPlan, TableScan, TryCast};

use crate::types::{ColumnError, Columns, Type, TypeError};

/// Why each column may not be read as it is, by its place; `None` for one that may.
pub type Reasons = Vec<Option<TypeError>>;

pub fn reasons_of(columns: &Columns, schema: &DFSchema) -> Reasons {
    schema.fields().iter().map(|field| columns.get(field.name())?.unsupported.clone()).collect()
}

/// An error for the first of `reasons`, which are of the columns of `schema`.
pub fn refuse_any(schema: &DFSchema, reasons: &Reasons) -> Result<()> {
    let found = schema.fields().iter().zip(reasons).find_map(|(field, reason)| Some((field, reason.clone()?)));
    found.map_or(Ok(()), |(field, error)| Err(ColumnError { column: field.name().clone(), error }.into()))
}

/// An error if `expr`, over the columns of `schema`, reads one of them as it is.
pub fn check(expr: &Expr, schema: &DFSchema, reasons: &Reasons) -> Result<()> {
    let scope = Scope { schema, reasons };
    Walk { tables: &|_| None, outer: Vec::new() }.check(expr, &scope)
}

/// Those of the columns `plan` gives, or an error if it reads one otherwise. `tables` are the columns of what it scans.
pub fn given_by(plan: &LogicalPlan, tables: &dyn Fn(&TableScan) -> Option<Columns>) -> Result<Reasons> {
    Walk { tables, outer: Vec::new() }.plan(plan)
}

struct Scope<'a> {
    schema: &'a DFSchema,
    reasons: &'a Reasons,
}

impl<'a> Scope<'a> {
    fn reason(&self, column: &Column) -> Option<&'a TypeError> {
        self.reasons.get(self.schema.maybe_index_of_column(column)?)?.as_ref()
    }
}

struct Walk<'a> {
    tables: &'a dyn Fn(&TableScan) -> Option<Columns>,
    /// Those a subquery is within, the innermost last.
    outer: Vec<(DFSchemaRef, Reasons)>,
}

impl Walk<'_> {
    fn outer_reason(&self, column: &Column) -> Option<&TypeError> {
        self.outer.iter().rev().find_map(|(schema, reasons)| Scope { schema, reasons }.reason(column))
    }

    fn reason<'r>(&'r self, expr: &Expr, scope: &'r Scope<'_>) -> Option<&'r TypeError> {
        match expr {
            Expr::Column(column) => scope.reason(column),
            Expr::OuterReferenceColumn(_, column) => self.outer_reason(column),
            Expr::Alias(alias) => self.reason(&alias.expr, scope),
            _ => None,
        }
    }

    fn plan(&self, plan: &LogicalPlan) -> Result<Reasons> {
        if let LogicalPlan::TableScan(scan) = plan {
            let Some(columns) = (self.tables)(scan) else {
                return Ok(vec![None; scan.projected_schema.fields().len()]);
            };
            let all = DFSchema::try_from(scan.source.schema().as_ref().clone())?;
            let reasons = reasons_of(&columns, &all);
            scan.filters.iter().try_for_each(|filter| {
                let unqualified = filter.clone().transform(|e| {
                    Ok(match e {
                        Expr::Column(c) => Transformed::yes(Expr::Column(Column::from_name(c.name))),
                        e => Transformed::no(e),
                    })
                })?;
                self.check(&unqualified.data, &Scope { schema: &all, reasons: &reasons })
            })?;
            return Ok(reasons_of(&columns, &scan.projected_schema));
        }
        let mut schema = DFSchema::empty();
        let mut reasons = Reasons::new();
        let inputs = plan.inputs();
        let given = inputs.iter().map(|input| self.plan(input)).collect::<Result<Vec<_>>>()?;
        if let LogicalPlan::Union(_) = plan {
            let width = plan.schema().fields().len();
            return Ok((0..width).map(|at| given.iter().find_map(|reasons| reasons[at].clone())).collect());
        }
        for (input, given) in inputs.iter().zip(&given) {
            schema = if schema.fields().is_empty() {
                input.schema().as_ref().clone()
            } else {
                schema.join(input.schema())?
            };
            reasons.extend(given.iter().cloned());
        }
        let scope = Scope { schema: &schema, reasons: &reasons };
        if let LogicalPlan::Projection(projection) = plan {
            return projection
                .expr
                .iter()
                .map(|expr| match self.reason(expr, &scope) {
                    Some(reason) => Ok(Some(reason.clone())),
                    None => self.check(expr, &scope).map(|()| None),
                })
                .collect();
        }
        plan.apply_expressions(|expr| self.check(expr, &scope).map(|()| TreeNodeRecursion::Continue))?;
        let width = plan.schema().fields().len();
        Ok(match plan {
            LogicalPlan::Filter(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::Repartition(_)
            | LogicalPlan::Subquery(_)
            | LogicalPlan::SubqueryAlias(_) => reasons,
            LogicalPlan::Window(_) => {
                reasons.resize(width, None);
                reasons
            }
            LogicalPlan::Join(join) => match join.join_type {
                JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => reasons,
                JoinType::LeftSemi | JoinType::LeftAnti => given[0].clone(),
                JoinType::RightSemi | JoinType::RightAnti => given[1].clone(),
                JoinType::LeftMark => [&given[0][..], &[None]].concat(),
                JoinType::RightMark => [&given[1][..], &[None]].concat(),
            },
            LogicalPlan::Distinct(Distinct::On(_)) | LogicalPlan::Aggregate(_) => vec![None; width],
            _ => {
                refuse_any(&schema, &reasons)?;
                vec![None; width]
            }
        })
    }

    fn check(&self, expr: &Expr, scope: &Scope<'_>) -> Result<()> {
        let read_as_it_is = |expr: &Expr, reason: &TypeError| {
            let column = match expr {
                Expr::Column(column) | Expr::OuterReferenceColumn(_, column) => column.name.clone(),
                other => other.schema_name().to_string(),
            };
            Err(ColumnError { column, error: reason.clone() }.into())
        };
        expr.apply(|e| {
            let allowed = match e {
                Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) => {
                    let is_text = Type::try_from(field.as_ref()) == Ok(Type::Text);
                    is_text && matches!(self.reason(expr, scope), Some(TypeError::OnlyAsText(_)))
                }
                Expr::IsNull(expr) | Expr::IsNotNull(expr) => self.reason(expr, scope).is_some(),
                Expr::AggregateFunction(call) if call.func.name() == "count" && !call.params.distinct => {
                    call.params.filter.is_none() && call.params.args.iter().all(|arg| self.reason(arg, scope).is_some())
                }
                _ => false,
            };
            if allowed {
                return Ok(TreeNodeRecursion::Jump);
            }
            let subquery = match e {
                Expr::ScalarSubquery(subquery)
                | Expr::Exists(Exists { subquery, .. })
                | Expr::InSubquery(InSubquery { subquery, .. })
                | Expr::SetComparison(SetComparison { subquery, .. }) => Some(subquery),
                _ => None,
            };
            if let Some(subquery) = subquery {
                let mut outer = self.outer.clone();
                outer.push((Arc::new(scope.schema.clone()), scope.reasons.clone()));
                let given = Walk { tables: self.tables, outer }.plan(&subquery.subquery)?;
                if !matches!(e, Expr::Exists(_)) {
                    refuse_any(subquery.subquery.schema(), &given)?;
                }
            }
            match e {
                Expr::Column(_) | Expr::OuterReferenceColumn(..) => match self.reason(e, scope) {
                    Some(reason) => read_as_it_is(e, reason),
                    None => Ok(TreeNodeRecursion::Continue),
                },
                _ => Ok(TreeNodeRecursion::Continue),
            }
        })
        .map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::empty::EmptyTable;
    use datafusion::prelude::SessionContext;

    use super::*;

    /// `t (id, m)` and `u (id, m)`, whose `m` is only read as text.
    fn given(sql: &str) -> Result<Vec<bool>> {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("m", DataType::Float16, true),
            Field::new("s", DataType::Struct(Default::default()), true),
        ]);
        let columns = Columns::of_table(&schema);
        let context = SessionContext::new();
        for name in ["t", "u"] {
            context.register_table(name, Arc::new(EmptyTable::new(Arc::clone(columns.arrow())))).unwrap();
        }
        let plan = futures::executor::block_on(context.state().create_logical_plan(sql)).unwrap();
        let reasons = given_by(&plan, &|_| Some(columns.clone()))?;
        assert_eq!(reasons.len(), plan.schema().fields().len(), "{sql}");
        Ok(reasons.iter().map(Option::is_some).collect())
    }

    #[test]
    fn may_be_passed_on_or_read_as_text() {
        for (sql, expected) in [
            ("SELECT id FROM t", vec![false]),
            ("SELECT m FROM t", vec![true]),
            ("SELECT m::VARCHAR, id FROM t", vec![false, false]),
            ("SELECT x.m::VARCHAR FROM (SELECT m, id FROM t ORDER BY id LIMIT 1) x", vec![false]),
            ("SELECT id FROM t WHERE m::VARCHAR = '1' AND m IS NOT NULL", vec![false]),
            ("SELECT m::VARCHAR, count(*), count(m) FROM t GROUP BY m::VARCHAR", vec![false, false, false]),
            ("SELECT t.id, u.m FROM t JOIN u ON t.id = u.id", vec![false, true]),
            ("SELECT t.* FROM t LEFT SEMI JOIN u ON t.id = u.id", vec![false, true, true]),
            ("SELECT id, m FROM t UNION ALL SELECT id, 'x' FROM t", vec![false, true]),
            ("SELECT id, row_number() OVER (ORDER BY id) FROM t", vec![false, false]),
            ("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.m::VARCHAR = t.m::VARCHAR)", vec![false]),
        ] {
            assert_eq!(given(sql).unwrap_or_else(|e| panic!("{sql}: {e}")), expected, "{sql}");
        }
    }

    #[test]
    fn may_not_be_read_otherwise() {
        for sql in [
            "SELECT upper(m) FROM t",
            "SELECT id FROM t WHERE m = '1'",
            "SELECT id FROM t ORDER BY m",
            "SELECT count(*) FROM t GROUP BY m",
            "SELECT count(DISTINCT m) FROM t",
            "SELECT max(m) FROM t",
            "SELECT DISTINCT m FROM t",
            "SELECT t.id FROM t JOIN u ON t.m = u.m",
            "SELECT row_number() OVER (ORDER BY m) FROM t",
            "SELECT id FROM t WHERE m::VARCHAR IN (SELECT m FROM u)",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = 1 AND t.m = 'x')",
            "SELECT m::VARCHAR FROM t WHERE m > 'x'",
        ] {
            let error = given(sql).expect_err(sql).to_string();
            assert!(error.contains("column \"m\": Float16 is not a type"), "{sql}: {error}");
        }
        let error = given("SELECT s::VARCHAR FROM t").unwrap_err().to_string();
        assert!(error.contains("column \"s\": Struct"), "{error}");
    }
}
