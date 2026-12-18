//! Columns of a type that is not supported. Each is held as its text, and labelled so (`Columns::new`); a query may read
//! one only where it casts it to another type, tests it for NULL or counts it. Compared, sorted or shown as it is, it would
//! be taken for a text. DataFusion keeps a column's label wherever it is passed on as it is.

use std::collections::HashMap;

use datafusion::arrow::datatypes::Field;
use datafusion::common::DFSchema;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::error::Result;
use datafusion::logical_expr::expr::{InSubquery, SetComparison};
use datafusion::logical_expr::{Cast, Distinct, Expr, LogicalPlan, TryCast};

use crate::types::{ColumnError, Type, TypeError};

/// The Arrow extension type of a column held as text. A cast drops it, as of any extension type.
pub const LABEL: &str = "n6k.unsupported";

/// The label of the column `column` held as text, as `reason` reads it.
pub(crate) fn label(column: &str, reason: &TypeError) -> HashMap<String, String> {
    let (named, as_text) = match reason {
        TypeError::OnlyAsText(named) => (named.clone(), true),
        TypeError::Unsupported(named) => (named.clone(), false),
        other => (other.to_string(), false),
    };
    let said = format!("{}\t{named}\t{column}", if as_text { "text" } else { "none" });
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
    let (as_text, named, column) = (said.next()?, said.next()?.to_owned(), said.next()?.to_owned());
    let error = if as_text == "text" { TypeError::OnlyAsText(named) } else { TypeError::Unsupported(named) };
    Some(ColumnError { column, error })
}

/// An error for the first of `schema`'s columns that is held as text: a query gives those only as text.
pub fn refuse_any(schema: &DFSchema) -> Result<()> {
    schema.fields().iter().find_map(|field| reason(field)).map_or(Ok(()), |reason| Err(reason.into()))
}

/// An error if `plan` reads a column held as text otherwise than as text.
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

/// Whether `expr` is a column held as its text.
pub(crate) fn held_as_text(expr: &Expr, schema: &DFSchema) -> bool {
    matches!(bare(expr, schema), Some(ColumnError { error: TypeError::OnlyAsText(_), .. }))
}

/// An error if `expr`, over the columns of `schema`, reads one held as text otherwise than as text.
pub fn check_expr(expr: &Expr, schema: &DFSchema) -> Result<()> {
    expr.apply(|e| {
        let allowed = match e {
            Expr::Cast(Cast { expr, field }) => Type::try_from(field.as_ref()).is_ok() && held_as_text(expr, schema),
            Expr::TryCast(TryCast { expr, field }) => {
                Type::try_from(field.as_ref()) == Ok(Type::Text) && held_as_text(expr, schema)
            }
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
        check(&plan)?;
        Ok(plan.schema().fields().iter().map(|field| reason(field).is_some()).collect())
    }

    #[test]
    fn may_be_passed_on_or_read_as_text() {
        for (sql, expected) in [
            ("SELECT id FROM t", vec![false]),
            ("SELECT m FROM t", vec![true]),
            ("SELECT m::VARCHAR, id FROM t", vec![false, false]),
            ("SELECT m::INTEGER AS i, m::UUID AS u FROM t WHERE m::DOUBLE > 1", vec![false, false]),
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
        for sql in ["SELECT s::VARCHAR FROM t", "SELECT s::INTEGER FROM t", "SELECT TRY_CAST(m AS INTEGER) FROM t"] {
            let error = given(sql).expect_err(sql).to_string();
            assert!(error.contains("is not a type"), "{sql}: {error}");
        }
    }

    /// `m`, held as the text in `held`, cast by `sql`.
    fn cast(held: &str, sql: &str) -> Result<String> {
        use datafusion::arrow::array::{RecordBatch, StringArray};
        use datafusion::arrow::util::display::array_value_to_string;
        use datafusion::datasource::MemTable;

        let columns = Columns::new(vec![crate::types::Column::only_as_text("m", "money", true)]);
        let batch = RecordBatch::try_new(Arc::clone(columns.arrow()), vec![Arc::new(StringArray::from(vec![held]))])?;
        let context = SessionContext::new();
        context.register_table("t", Arc::new(MemTable::try_new(Arc::clone(columns.arrow()), vec![vec![batch]])?))?;
        let plan = futures::executor::block_on(context.state().create_logical_plan(&format!("SELECT {sql} FROM t")))?;
        check(&plan)?;
        let plan = crate::align::aligned(plan)?;
        let batches = futures::executor::block_on(async { context.execute_logical_plan(plan).await?.collect().await })?;
        Ok(array_value_to_string(batches[0].column(0), 0)?)
    }

    #[test]
    fn casts_are_of_the_text_and_exact() {
        let uuid = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
        for (held, sql, expected) in [
            ("7", "m::INTEGER", "7"),
            ("1.5", "m::DECIMAL(10,2)", "1.50"),
            ("1.5", "m::DOUBLE", "1.5"),
            (uuid, "m::UUID::VARCHAR", uuid),
            ("$1.00", "m::VARCHAR", "$1.00"),
        ] {
            assert_eq!(cast(held, sql).unwrap_or_else(|e| panic!("{sql}: {e}")), expected, "{sql}");
        }
        for (held, sql) in
            [("abc", "m::INTEGER"), ("1.5", "m::INTEGER"), ("1.234", "m::DECIMAL(10,2)"), ("x", "m::UUID")]
        {
            assert!(cast(held, sql).is_err(), "{held} {sql}");
        }
    }
}
