//! What a view hides stays below a `Fence`: nothing of the client's runs on it, whose errors could tell of it.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field};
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
        DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(FederatedPlanner::new()), Arc::new(FencePlanner)])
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
    let is_text = |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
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
            like.escape_char.is_none()
                && matches!(&*like.pattern, Expr::Literal(ScalarValue::Utf8(Some(p)), _) if !p.contains('\\'))
        }
        Expr::ScalarFunction(call) => ["upper", "lower"].contains(&call.name()),
        Expr::Cast(cast) => match cast.expr.get_type(schema) {
            Ok(from) => {
                let to = cast.field.data_type();
                let of = |held: &DataType| Type::try_from(&Field::new("", held.clone(), true));
                let widens = match (of(&from), of(to)) {
                    // The nearest there is.
                    (Ok(Type::Int(_)), Ok(Type::Float(Float::F64))) => true,
                    (Ok(from), Ok(to)) => from.widens_to(&to),
                    _ => false,
                };
                from == *to || is_text(to) || widens
            }
            Err(_) => false,
        },
        _ => false,
    };
    expr.exists(|e| Ok(!safe(e))).unwrap_or(true)
}
