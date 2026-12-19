//! What a client's plan may reach, once `Reader` has read it, which refuses what it does not list. `check_logical`
//! refuses every node it does not know too: a plan must pass both.

use std::sync::Arc;

use datafusion::arrow::datatypes::Field;
use datafusion::common::DFSchema;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::{Cast, Expr, LogicalPlan, TryCast};

use crate::error::LinkError;
use crate::session::{Name, SEAMS, Seam};
use n6k_fusion_core::database::Database;
use n6k_fusion_core::single::AtMostOne;
use n6k_fusion_core::types::Type;
use n6k_fusion_executor_datafusion::functions::undeclared;

/// Whether a function of these arguments is there.
pub type HasFunction<'a> = dyn Fn(&str, &[Type]) -> bool + 'a;

/// Only plain relational nodes, scanning only tables the reader has `named` or the rows of its `seams`.
pub fn check_logical(plan: &LogicalPlan, named: &[Name], seams: &[Arc<Seam>]) -> Result<(), LinkError> {
    let known = |catalog: &str, schema: &str, table: &str| {
        (catalog, schema) == SEAMS && seams.iter().any(|seam| seam.id.to_string() == table)
            || named.iter().any(|(c, s, t)| (c.as_str(), s.as_str(), t.as_str()) == (catalog, schema, table))
    };
    let mut refusal = None;
    plan.apply_with_subqueries(|node| {
        let problem = match node {
            LogicalPlan::TableScan(scan) => {
                let name = &scan.table_name;
                let schema = name.schema().unwrap_or("main");
                // A name without a catalog is of the link's own, which the reader has written out.
                let known = match name.catalog() {
                    Some(catalog) => known(catalog, schema, name.table()),
                    None => named.iter().any(|(_, s, t)| (s.as_str(), t.as_str()) == (schema, name.table())),
                };
                (!known).then(|| format!("a scan of {name}"))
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
            LogicalPlan::Extension(node) if AtMostOne::of(node).is_some() => None,
            other => Some(format!("a {} node", other.display())),
        };
        match problem {
            Some(problem) => {
                refusal = Some(LinkError::refused(problem));
                Ok(TreeNodeRecursion::Stop)
            }
            None => Ok(TreeNodeRecursion::Continue),
        }
    })?;
    refusal.map_or(Ok(()), Err)
}

/// Every call in `expr` is one `database`, whose link the plan came on, says it has, and every type one of fusion's.
pub fn check_calls(expr: &Expr, schema: &DFSchema, database: &dyn Database) -> Result<(), LinkError> {
    check_calls_by(expr, schema, &|name, args| database.has_function(name, args))
}

/// `check_calls`, of what `has` says there is.
pub fn check_calls_by(expr: &Expr, schema: &DFSchema, has: &HasFunction<'_>) -> Result<(), LinkError> {
    check_types(expr)?;
    match undeclared(expr, schema, has)? {
        Some(call) => Err(LinkError::refused(format!("the function {call}"))),
        None => Ok(()),
    }
}

/// What a client names as a type Substrait has may still be none of fusion's.
fn check_types(expr: &Expr) -> Result<(), LinkError> {
    let mut unsupported = Ok(());
    expr.apply(|e| {
        let found = match e {
            Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => Type::try_from(field.as_ref()),
            Expr::Literal(value, labelled) => {
                let field = Field::new("", value.data_type(), true);
                Type::try_from(
                    &labelled.as_ref().map_or_else(|| field.clone(), |l| field.clone().with_metadata(l.to_hashmap())),
                )
            }
            _ => return Ok(TreeNodeRecursion::Continue),
        };
        unsupported = found.map(drop);
        Ok(if unsupported.is_err() { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    Ok(unsupported?)
}

/// `check_calls` of every expression in the plan.
pub fn check_functions(plan: &LogicalPlan, database: &dyn Database) -> Result<(), LinkError> {
    check_functions_by(plan, &|name, args| database.has_function(name, args))
}

/// `check_functions`, of what `has` says there is.
pub fn check_functions_by(plan: &LogicalPlan, has: &HasFunction<'_>) -> Result<(), LinkError> {
    let mut refusal = Ok(());
    plan.apply_with_subqueries(|node| {
        let mut schema = DFSchema::empty();
        for input in node.inputs() {
            schema.merge(input.schema());
        }
        node.apply_expressions(|expr| {
            refusal = check_calls_by(expr, &schema, has);
            Ok(if refusal.is_err() { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
        })
    })?;
    refusal
}
