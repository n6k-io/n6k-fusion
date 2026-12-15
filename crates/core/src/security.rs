//! What a client's plan may reach. Fails closed: anything not recognised is refused.

use std::collections::HashSet;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::{Expr, LogicalPlan};
use serde_json::Value as Json;

use crate::link::LinkError;

/// Substrait relation kinds that read outside the registered tables or change state.
const FORBIDDEN_RELATIONS: &[&str] = &[
    "localFiles",
    "extensionTable",
    "write",
    "ddl",
    "update",
    "exchange",
    "expand",
    "reference",
];
const EXTENSION_RELATIONS: &[&str] = &["extensionSingle", "extensionMulti", "extensionLeaf"];
const CROSSING_PREFIX: &str = "type.googleapis.com/crossing.";
/// Crossing's relations n6k-fusion serves; other crossing relations are not served yet.
const SERVED_CROSSING: &[&str] = &["Slice", "Seam", "Write"];

/// The `(catalog, schema, table)`s a statement may name: those of every database open on its
/// socket. A name without a catalog means `catalog`, the statement's own.
pub struct Reachable<'a> {
    pub catalog: &'a str,
    pub tables: HashSet<(String, String, String)>,
}

impl Reachable<'_> {
    fn contains(&self, catalog: Option<&str>, schema: &str, table: &str) -> bool {
        let catalog = catalog.unwrap_or(self.catalog);
        self.tables.contains(&(catalog.to_owned(), schema.to_owned(), table.to_owned()))
    }
}

fn refuse(message: String) -> LinkError {
    LinkError::permission(format!("n6k-fusion refuses {message}"))
}

/// The plan's JSON, before anything runs.
pub fn check_plan(plan: &Json, reachable: &Reachable<'_>) -> Result<(), LinkError> {
    match plan {
        Json::Object(map) => {
            for (key, value) in map {
                if FORBIDDEN_RELATIONS.contains(&key.as_str()) {
                    return Err(refuse(format!("a {key} relation")));
                }
                if EXTENSION_RELATIONS.contains(&key.as_str()) {
                    check_extension(value)?;
                }
                if key == "namedTable" {
                    check_named_table(value, reachable)?;
                }
                check_plan(value, reachable)?;
            }
            Ok(())
        }
        Json::Array(items) => items.iter().try_for_each(|item| check_plan(item, reachable)),
        _ => Ok(()),
    }
}

fn check_extension(relation: &Json) -> Result<(), LinkError> {
    let kind = relation.get("detail").and_then(|d| d.get("@type")).and_then(Json::as_str).unwrap_or_default();
    match kind.strip_prefix(CROSSING_PREFIX) {
        Some(name) if SERVED_CROSSING.contains(&name) => Ok(()),
        Some(name) => Err(LinkError::not_implemented(format!("n6k-fusion does not serve crossing.{name} yet"))),
        None => Err(refuse(format!("the extension relation {kind:?}"))),
    }
}

fn check_named_table(named: &Json, reachable: &Reachable<'_>) -> Result<(), LinkError> {
    let names: Vec<&str> = named
        .get("names")
        .and_then(Json::as_array)
        .map(|names| names.iter().filter_map(Json::as_str).collect())
        .unwrap_or_default();
    let found = match names[..] {
        [catalog, schema, table] => reachable.contains(Some(catalog), schema, table),
        [schema, table] => reachable.contains(None, schema, table),
        _ => false,
    };
    if found { Ok(()) } else { Err(refuse(format!("the table {names:?}"))) }
}

/// The plan DataFusion built from it: only plain relational nodes, scanning only registered tables.
pub fn check_logical(plan: &LogicalPlan, reachable: &Reachable<'_>) -> Result<(), LinkError> {
    let mut refusal = None;
    plan.apply_with_subqueries(|node| {
        let problem = match node {
            LogicalPlan::TableScan(scan) => {
                let name = &scan.table_name;
                let schema = name.schema().unwrap_or("main");
                (!reachable.contains(name.catalog(), schema, name.table())).then(|| format!("a scan of {name}"))
            }
            LogicalPlan::Projection(_)
            | LogicalPlan::Filter(_)
            | LogicalPlan::Window(_)
            | LogicalPlan::Aggregate(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Join(_)
            | LogicalPlan::Repartition(_)
            | LogicalPlan::Union(_)
            | LogicalPlan::EmptyRelation(_)
            | LogicalPlan::Subquery(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::Values(_)
            | LogicalPlan::Distinct(_)
            | LogicalPlan::Unnest(_) => None,
            other => Some(format!("a {} node", other.display())),
        };
        match problem {
            Some(problem) => {
                refusal = Some(refuse(problem));
                Ok(TreeNodeRecursion::Stop)
            }
            None => Ok(TreeNodeRecursion::Continue),
        }
    })?;
    refusal.map_or(Ok(()), Err)
}

/// For a database that receives generated SQL: no literal may hold a backslash. DataFusion's SQL
/// unparser (sqlparser) leaves a quote that follows a backslash undoubled, and Postgres reads a
/// backslash as an ordinary character, so `'a\'` would end the literal early and the rest of the
/// client's string would run as SQL.
pub fn check_sql_literals(plan: &LogicalPlan) -> Result<(), LinkError> {
    let mut refusal = None;
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|e| {
                if let Expr::Literal(value, _) = e
                    && value.to_string().contains('\\')
                {
                    refusal = Some(refuse("a literal containing a backslash for a database that receives SQL".into()));
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        Ok(if refusal.is_some() { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    refusal.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reachable() -> Reachable<'static> {
        Reachable {
            catalog: "db",
            tables: [("db".to_owned(), "main".to_owned(), "items".to_owned())].into_iter().collect(),
        }
    }

    #[test]
    fn every_captured_read_plan_passes() {
        for name in ["scan", "project_filter", "limit_sort", "agg", "in_like_case", "window", "near_join"] {
            let path = format!("{}/../../tests/fixtures/plans/{name}.json", env!("CARGO_MANIFEST_DIR"));
            let json: Json = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
            check_plan(&json, &reachable()).unwrap_or_else(|e| panic!("{name}: {}", e.message));
        }
    }

    #[test]
    fn refuses_forbidden_relation_anywhere() {
        let json = serde_json::json!({"a": [{"b": {"localFiles": {}}}]});
        assert_eq!(check_plan(&json, &reachable()).unwrap_err().exception_type, "Permission");
    }
}
