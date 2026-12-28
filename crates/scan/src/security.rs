//! What a client's plan may reach, once `Reader` has read it, which refuses what it does not list. `check_logical`
//! refuses every node it does not know too: a plan must pass both.

use datafusion::arrow::datatypes::Field;
use datafusion::common::DFSchema;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::{Cast, Expr, Extension, LogicalPlan, TryCast};

use datafusion::error::Result;

use crate::calls::{allows, undeclared};
use crate::error::{Error, external};
use crate::fence::Fence;
use crate::own::Own;
use crate::series::Series;
use crate::single::AtMostOne;
use crate::types::Type;

fn is_ours(node: &Extension) -> bool {
    AtMostOne::of(node).is_some() || Fence::of(node).is_some() || Series::of(node).is_some() || Own::of(node).is_some()
}

/// Only plain relational nodes, scanning only the tables, as `(schema, table)`, the reader has `named`.
pub fn check_logical(plan: &LogicalPlan, named: &[(String, String)]) -> Result<()> {
    plan.apply_with_subqueries(|node| {
        let problem = match node {
            LogicalPlan::TableScan(scan) => {
                let name = &scan.table_name;
                let known = named.iter().any(|(s, t)| (Some(s.as_str()), t.as_str()) == (name.schema(), name.table()));
                (!known || name.catalog().is_some()).then(|| format!("a scan of {name}"))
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
            LogicalPlan::Extension(node) if is_ours(node) => None,
            other => Some(format!("a {} node", other.display())),
        };
        match problem {
            Some(problem) => Err(external(Error::refused(problem))),
            None => Ok(TreeNodeRecursion::Continue),
        }
    })
    .map(drop)
}

/// Every call in `expr` is one the server runs, and every type one of fusion's.
pub fn check_calls(expr: &Expr, schema: &DFSchema) -> Result<()> {
    check_types(expr)?;
    match undeclared(expr, schema, allows)? {
        Some(call) => Err(external(Error::refused(format!("the function {call}")))),
        None => Ok(()),
    }
}

/// What a client names as a type Substrait has may still be none of fusion's.
fn check_types(expr: &Expr) -> Result<()> {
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
    unsupported.map_err(external)
}

/// `check_calls` of every expression in the plan.
pub fn check_functions(plan: &LogicalPlan) -> Result<()> {
    let mut refusal = Ok(());
    plan.apply_with_subqueries(|node| {
        let mut schema = DFSchema::empty();
        for input in node.inputs() {
            schema.merge(input.schema());
        }
        node.apply_expressions(|expr| {
            refusal = check_calls(expr, &schema);
            Ok(if refusal.is_err() { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
        })
    })?;
    refusal
}
