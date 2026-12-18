//! Columns of a type that is not supported. Only their source reads them: anything else that does is refused. Here only
//! whether each value is NULL is held, and labelled so (`Columns::new`): a query may test it for NULL or count it.
//! DataFusion keeps a column's label wherever it is passed on as it is.

use std::collections::HashMap;

use datafusion::arrow::datatypes::Field;
use datafusion::common::DFSchema;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::error::Result;
use datafusion::logical_expr::expr::{InSubquery, SetComparison};
use datafusion::logical_expr::{Distinct, Expr, LogicalPlan};

use crate::types::{ColumnError, TypeError};

/// The Arrow extension type of a column its source alone reads. A cast drops it, as of any extension type.
pub const LABEL: &str = "n6k.unsupported";

/// The label of the column `column`, as `reason` reads it.
pub(crate) fn label(column: &str, reason: &TypeError) -> HashMap<String, String> {
    let (named, at_source) = match reason {
        TypeError::AtSource(named) => (named.clone(), true),
        TypeError::Unsupported(named) => (named.clone(), false),
        other => (other.to_string(), false),
    };
    let said = format!("{}\t{named}\t{column}", if at_source { "source" } else { "none" });
    HashMap::from([
        ("ARROW:extension:name".to_owned(), LABEL.to_owned()),
        ("ARROW:extension:metadata".to_owned(), said),
    ])
}

/// Why `field` may not be read as it is, naming the table's column it is of.
pub fn reason(field: &Field) -> Option<ColumnError> {
    if field.extension_type_name() != Some(LABEL) {
        return None;
    }
    // The column's name may hold anything, so it comes last.
    let mut said = field.extension_type_metadata()?.splitn(3, '\t');
    let (at_source, named, column) = (said.next()?, said.next()?.to_owned(), said.next()?.to_owned());
    let error = if at_source == "source" { TypeError::AtSource(named) } else { TypeError::Unsupported(named) };
    Some(ColumnError { column, error })
}

/// An error for the first of `schema`'s columns that its source alone reads.
pub fn refuse_any(schema: &DFSchema) -> Result<()> {
    schema.fields().iter().find_map(|field| reason(field)).map_or(Ok(()), |reason| Err(reason.into()))
}

/// An error if `plan`, which runs here, reads a column its source alone reads, but to test it for NULL or count it. A
/// part of it a source runs is not looked into.
pub fn check(plan: &LogicalPlan) -> Result<()> {
    plan.apply_with_subqueries(|node| {
        let mut schema = DFSchema::empty();
        for input in node.inputs() {
            schema.merge(input.schema());
        }
        match node {
            LogicalPlan::TableScan(scan) => {
                let all = DFSchema::try_from(scan.source.schema().as_ref().clone())?;
                for filter in &scan.filters {
                    check_expr(&strip(filter.clone())?, &all)?;
                }
                return Ok(TreeNodeRecursion::Continue);
            }
            LogicalPlan::Projection(projection) => {
                for expr in &projection.expr {
                    if bare(expr, &schema).is_none() {
                        check_expr(expr, &schema)?;
                    }
                }
                return Ok(TreeNodeRecursion::Continue);
            }
            LogicalPlan::Distinct(Distinct::All(input)) => refuse_any(input.schema())?,
            LogicalPlan::Filter(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::Repartition(_)
            | LogicalPlan::Subquery(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Union(_)
            | LogicalPlan::Join(_)
            | LogicalPlan::Window(_)
            | LogicalPlan::Aggregate(_)
            | LogicalPlan::Distinct(Distinct::On(_))
            | LogicalPlan::Values(_)
            | LogicalPlan::EmptyRelation(_) => {}
            _ => refuse_any(&schema)?,
        }
        node.apply_expressions(|expr| check_expr(expr, &schema).map(|()| TreeNodeRecursion::Continue))
    })
    .map(|_| ())
}

/// `expr` with each column named by its name alone, as a scan's filters are of its own columns.
fn strip(expr: Expr) -> Result<Expr> {
    use datafusion::common::tree_node::Transformed;
    expr.transform(|e| match e {
        Expr::Column(c) => Ok(Transformed::yes(Expr::Column(datafusion::common::Column::from_name(c.name)))),
        e => Ok(Transformed::no(e)),
    })
    .map(|t| t.data)
}

/// Why the column `expr` is may not be read as it is, if it is one.
fn bare(expr: &Expr, schema: &DFSchema) -> Option<ColumnError> {
    match expr {
        Expr::Column(column) => reason(schema.qualified_field_from_column(column).ok()?.1),
        Expr::OuterReferenceColumn(field, _) => reason(field),
        Expr::Alias(alias) => bare(&alias.expr, schema),
        _ => None,
    }
}

/// Whether `expr` is a column whose source reads it, as `cast` asks.
pub(crate) fn is_read_at_source(expr: &Expr, schema: &DFSchema) -> bool {
    matches!(bare(expr, schema), Some(ColumnError { error: TypeError::AtSource(_), .. }))
}

/// An error if `expr`, over the columns of `schema`, reads one its source alone reads, but to test it for NULL or count
/// it.
pub fn check_expr(expr: &Expr, schema: &DFSchema) -> Result<()> {
    expr.apply(|e| {
        let allowed = match e {
            Expr::IsNull(expr) | Expr::IsNotNull(expr) => bare(expr, schema).is_some(),
            Expr::AggregateFunction(call) if call.func.name() == "count" && !call.params.distinct => {
                call.params.filter.is_none() && call.params.args.iter().all(|arg| bare(arg, schema).is_some())
            }
            _ => false,
        };
        if allowed {
            return Ok(TreeNodeRecursion::Jump);
        }
        match e {
            Expr::InSubquery(InSubquery { subquery, .. }) | Expr::SetComparison(SetComparison { subquery, .. }) => {
                refuse_any(subquery.subquery.schema())?;
            }
            Expr::ScalarSubquery(subquery) => refuse_any(subquery.subquery.schema())?,
            Expr::Column(_) | Expr::OuterReferenceColumn(..) => {
                if let Some(reason) = bare(e, schema) {
                    return Err(reason.into());
                }
            }
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .map(|_| ())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Schema};
    use datafusion::datasource::empty::EmptyTable;
    use datafusion::prelude::SessionContext;

    use super::*;
    use crate::types::Columns;

    /// `t (id, m, s)` and `u (id, m, s)`, whose `m` and `s` only their source reads.
    fn given(sql: &str) -> Result<Vec<bool>> {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("m", DataType::Decimal128(10, -2), true),
            Field::new("s", DataType::Struct(Default::default()), true),
        ]);
        let columns = Columns::of_table(&schema);
        let context = SessionContext::new();
        for name in ["t", "u"] {
            context.register_table(name, Arc::new(EmptyTable::new(Arc::clone(columns.arrow())))).unwrap();
        }
        let plan = futures::executor::block_on(context.state().create_logical_plan(sql)).unwrap();
        check(&plan)?;
        Ok(plan.schema().fields().iter().map(|field| reason(field).is_some()).collect())
    }

    #[test]
    fn may_be_passed_on_tested_for_null_or_counted_here() {
        for (sql, expected) in [
            ("SELECT id FROM t", vec![false]),
            ("SELECT m FROM t", vec![true]),
            ("SELECT id FROM t WHERE m IS NOT NULL", vec![false]),
            ("SELECT count(*), count(m) FROM t", vec![false, false]),
            ("SELECT t.id, u.m FROM t JOIN u ON t.id = u.id", vec![false, true]),
            ("SELECT t.* FROM t LEFT SEMI JOIN u ON t.id = u.id", vec![false, true, true]),
            ("SELECT id, m FROM t UNION ALL SELECT id, m FROM u", vec![false, true]),
            ("SELECT id, row_number() OVER (ORDER BY id) FROM t", vec![false, false]),
        ] {
            assert_eq!(given(sql).unwrap_or_else(|e| panic!("{sql}: {e}")), expected, "{sql}");
        }
    }

    #[test]
    fn may_not_be_read_here() {
        for sql in [
            "SELECT m::VARCHAR FROM t",
            "SELECT m::INTEGER FROM t",
            "SELECT TRY_CAST(m AS INTEGER) FROM t",
            "SELECT upper(m) FROM t",
            "SELECT id FROM t WHERE m = '1'",
            "SELECT id FROM t ORDER BY m",
            "SELECT count(*) FROM t GROUP BY m",
            "SELECT count(DISTINCT m) FROM t",
            "SELECT max(m) FROM t",
            "SELECT DISTINCT m FROM t",
            "SELECT t.id FROM t JOIN u ON t.m = u.m",
            "SELECT row_number() OVER (ORDER BY m) FROM t",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = 1 AND t.m = 'x')",
        ] {
            let error = given(sql).expect_err(sql).to_string();
            assert!(
                error.contains("column \"m\": Decimal128(10, -2) is not a type n6k-fusion supports"),
                "{sql}: {error}"
            );
        }
        let error = given("SELECT s::VARCHAR FROM t").unwrap_err().to_string();
        assert!(error.contains("column \"s\": Struct"), "{error}");
    }
}
