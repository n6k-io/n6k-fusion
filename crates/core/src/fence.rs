//! What a view hides stays below a `Fence`: nothing of the client's runs on it, whose errors could tell of it.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, DFSchemaRef, ScalarValue};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::context::QueryPlanner;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{
    BinaryExpr, Expr, ExprSchemable, Extension, LogicalPlan, Operator, TableScan, UserDefinedLogicalNode,
    UserDefinedLogicalNodeCore,
};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, PlanProperties};
use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner};
use datafusion_federation::FederatedPlanner;

use crate::functions;
use crate::split;
use crate::types::{Float, Type};

/// A node no filter is pushed below, as is the default for one that is not DataFusion's.
#[derive(Debug, PartialEq, Eq, Hash, PartialOrd)]
pub struct Fence {
    pub input: LogicalPlan,
}

impl Fence {
    pub fn over(input: LogicalPlan) -> LogicalPlan {
        LogicalPlan::Extension(Extension { node: Arc::new(Self { input }) })
    }

    pub fn of(node: &Extension) -> Option<&Self> {
        node.node.as_any().downcast_ref()
    }
}

impl UserDefinedLogicalNodeCore for Fence {
    fn name(&self) -> &str {
        "Fence"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("Fence")
    }

    fn with_exprs_and_inputs(&self, _: Vec<Expr>, mut inputs: Vec<LogicalPlan>) -> Result<Self> {
        match (inputs.pop(), inputs.is_empty()) {
            (Some(input), true) => Ok(Self { input }),
            _ => Err(DataFusionError::Internal("a fence has one input".to_owned())),
        }
    }

    fn necessary_children_exprs(&self, output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        Some(vec![output_columns.to_vec()])
    }
}

/// Nor is one pushed below it here, as is the default too.
#[derive(Debug)]
struct Fenced(Arc<dyn ExecutionPlan>);

impl DisplayAs for Fenced {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Fence")
    }
}

impl ExecutionPlan for Fenced {
    fn name(&self) -> &str {
        "Fence"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.0.properties()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.0]
    }

    fn with_new_children(self: Arc<Self>, mut children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        match (children.pop(), children.is_empty()) {
            (Some(child), true) => Ok(Arc::new(Self(child))),
            _ => Err(DataFusionError::Internal("a fence has one input".to_owned())),
        }
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        self.0.execute(partition, context)
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
}

struct FencePlanner;

#[async_trait]
impl ExtensionPlanner for FencePlanner {
    async fn plan_extension(
        &self,
        _: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _: &[&LogicalPlan],
        inputs: &[Arc<dyn ExecutionPlan>],
        _: &dyn Session,
        _: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if !node.as_any().is::<Fence>() {
            return Ok(None);
        }
        let [input] = inputs else {
            return Err(DataFusionError::Internal("a fence has one input".to_owned()));
        };
        Ok(Some(Arc::new(Fenced(Arc::clone(input)))))
    }
}

/// `datafusion_federation::FederatedQueryPlanner`, for plans with fences.
#[derive(Debug)]
pub struct Planner;

#[async_trait]
impl QueryPlanner for Planner {
    async fn create_physical_plan(&self, plan: &LogicalPlan, session: &dyn Session) -> Result<Arc<dyn ExecutionPlan>> {
        crate::unsupported::check(plan)?;
        DefaultPhysicalPlanner::with_extension_planners(vec![
            Arc::new(FederatedPlanner::new()),
            Arc::new(FencePlanner),
            Arc::new(crate::single::Planner),
        ])
        .create_physical_plan(plan, session)
        .await
    }
}

/// Unless everything in `plan` is known not to fail on any row. `scan_fails`: whether reading a scan's rows can.
pub fn plan_can_fail(plan: &LogicalPlan, scan_fails: &dyn Fn(&TableScan) -> Result<bool>) -> Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        let schema = match split::scan(node) {
            Some((scan, _)) => {
                found |= scan_fails(scan)?;
                DFSchema::try_from_qualified_schema(scan.table_name.clone(), &scan.source.schema())?
            }
            // Without a schema every cast counts as one that can fail.
            None => node
                .inputs()
                .iter()
                .try_fold(DFSchema::empty(), |all, input| all.join(input.schema()))
                .unwrap_or_else(|_| DFSchema::empty()),
        };
        node.apply_expressions(|e| {
            found |= expression_can_fail(e, &schema);
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    Ok(found)
}

/// Unless everything in `expr` is known not to fail on any row.
pub fn expression_can_fail(expr: &Expr, schema: &DFSchema) -> bool {
    let safe = |e: &Expr| match e {
        Expr::Column(_)
        | Expr::Literal(..)
        | Expr::Alias(_)
        | Expr::Not(_)
        | Expr::IsNull(_)
        | Expr::IsNotNull(_)
        | Expr::IsTrue(_)
        | Expr::IsNotTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsNotFalse(_)
        | Expr::IsUnknown(_)
        | Expr::IsNotUnknown(_)
        | Expr::Between(_)
        | Expr::InList(_)
        | Expr::Case(_)
        | Expr::ScalarSubquery(_)
        // These run on the rows a `WHERE` has kept.
        | Expr::AggregateFunction(_)
        | Expr::WindowFunction(_) => true,
        Expr::BinaryExpr(BinaryExpr { op, .. }) => matches!(
            op,
            Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq
                | Operator::And
                | Operator::Or
                | Operator::IsDistinctFrom
                | Operator::IsNotDistinctFrom
        ),
        // A pattern ending in an escape fails on the rows that match up to it.
        Expr::Like(like) => {
            let escape = like.escape_char.unwrap_or('\\');
            matches!(&*like.pattern, Expr::Literal(ScalarValue::Utf8(Some(p)), _) if !p.contains(escape))
        }
        Expr::ScalarFunction(call) => {
            let types: Option<Vec<Type>> = call
                .args
                .iter()
                .map(|a| Type::try_from(a.to_field(schema).ok()?.1.as_ref()).ok())
                .collect();
            types.and_then(|types| functions::listed(call.name(), &types)).is_some_and(|f| f.leakproof)
        }
        Expr::Cast(cast) => {
            let from = cast.expr.to_field(schema).map(|(_, from)| Type::try_from(from.as_ref()));
            match (from, Type::try_from(cast.field.as_ref())) {
                // The nearest there is.
                (Ok(Ok(Type::Int(_))), Ok(Type::Float(Float::F64))) => true,
                (Ok(Ok(from)), Ok(to)) => from == to || to == Type::Text || from.widens_to(&to),
                _ => false,
            }
        }
        _ => false,
    };
    expr.exists(|e| Ok(!safe(e))).unwrap_or(true)
}

#[cfg(test)]
mod like_tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::logical_expr::expr::Like;
    use datafusion::logical_expr::{col, lit};

    use super::*;

    #[test]
    fn like_whose_escape_is_stated_cannot_fail() {
        let schema = DFSchema::try_from(Schema::new(vec![Field::new("s", DataType::Utf8, true)])).unwrap();
        let like = |pattern: &str, escape| {
            Expr::Like(Like::new(false, Box::new(col("s")), Box::new(lit(pattern)), escape, false))
        };
        assert!(!expression_can_fail(&like("a%", None), &schema));
        assert!(!expression_can_fail(&like("a%", Some('\\')), &schema));
        assert!(expression_can_fail(&like("a\\", Some('\\')), &schema));
        assert!(expression_can_fail(&like("a!", Some('!')), &schema));
    }
}
