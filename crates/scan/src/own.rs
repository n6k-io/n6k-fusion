//! What the protocol has relations for and DataFusion no operator.

mod as_of;
mod pivot;
mod positional;
mod sample;

use std::cmp::Ordering;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{DFSchema, DFSchemaRef, internal_err};
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNode, UserDefinedLogicalNodeCore};
use datafusion::physical_expr::{Distribution, EquivalenceProperties, OrderingRequirements};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, InputDistributionRequirements, Partitioning,
    PhysicalExpr, PlanProperties,
};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};

use datafusion::arrow::record_batch::RecordBatch;
use n6k_fusion_common::context;
use n6k_fusion_common::memory::ClientMemory;

pub use as_of::AsOf;
pub use pivot::Pivot;
pub use sample::Sample;

type Batches = BoxStream<'static, Result<RecordBatch>>;

const BATCH_ROWS: usize = 2_048;
/// The aggregates whose answer the order of their rows changes.
const BY_ORDER: [&str; 4] = ["array_agg", "string_agg", "first_value", "last_value"];

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Does {
    /// Nothing, but that DataFusion keeps the order of its input, which it drops where nothing it knows of is to have it.
    Ordered,
    /// The rows of each input of a union after those of the one before.
    InTurn,
    Positional,
    AsOf(AsOf),
    Sample(Sample),
    Pivot(Pivot),
}

impl Does {
    fn name(&self) -> &'static str {
        match self {
            Self::Ordered => "Ordered",
            Self::InTurn => "InTurn",
            Self::Positional => "PositionalJoin",
            Self::AsOf(_) => "AsOfJoin",
            Self::Sample(_) => "Sample",
            Self::Pivot(_) => "Pivot",
        }
    }

    fn schema(&self, inputs: &[LogicalPlan]) -> Result<DFSchema> {
        match (self, inputs) {
            (Self::Positional, [left, right]) => positional::schema(left.schema(), right.schema()),
            (Self::AsOf(join), [left, right]) => join.schema(left.schema(), right.schema()),
            (Self::Sample(_) | Self::Ordered | Self::InTurn, [input]) => Ok(input.schema().as_ref().clone()),
            (Self::Pivot(pivot), [input]) => pivot.schema(input.schema()),
            _ => internal_err!("a {} of {} inputs", self.name(), inputs.len()),
        }
    }
}

/// What gives `plan` its rows, but for what leaves them in their order.
fn source(mut plan: &LogicalPlan) -> &LogicalPlan {
    while let LogicalPlan::Projection(_)
    | LogicalPlan::SubqueryAlias(_)
    | LogicalPlan::Filter(_)
    | LogicalPlan::Limit(_) = plan
    {
        plan = plan.inputs()[0];
    }
    plan
}

/// Whether the rows of `plan` come in an order that it says.
pub fn is_ordered(plan: &LogicalPlan) -> bool {
    matches!(source(plan), LogicalPlan::Sort(_) | LogicalPlan::Union(_))
}

/// `plan`, whose rows stay in the order it says they come in, if it does.
pub fn ordered(plan: LogicalPlan) -> Result<LogicalPlan> {
    match &plan {
        LogicalPlan::Sort(_) => Own::over(Does::Ordered, vec![plan], Vec::new()),
        LogicalPlan::Union(_) => Own::over(Does::InTurn, vec![sides_ordered(plan)?], Vec::new()),
        _ if is_ordered(&plan) => {
            let input = ordered(LogicalPlan::clone(plan.inputs()[0]))?;
            plan.with_new_exprs(plan.expressions(), vec![input])
        }
        _ => Ok(plan),
    }
}

/// `plan`, a union, with `ordered` sides. A side that is a union itself is one with it.
fn sides_ordered(plan: LogicalPlan) -> Result<LogicalPlan> {
    let sides = plan.inputs().into_iter().cloned().map(|side| match side {
        LogicalPlan::Union(_) => sides_ordered(side),
        side => ordered(side),
    });
    let sides = sides.collect::<Result<_>>()?;
    plan.with_new_exprs(Vec::new(), sides)
}

/// `plan`, whose operators that go by the order of their input are given it in the one it says, and which gives its rows so.
pub fn orders_kept(plan: LogicalPlan) -> Result<LogicalPlan> {
    let goes_by_order = |node: &LogicalPlan| match node {
        LogicalPlan::Aggregate(aggregate) => aggregate.aggr_expr.iter().any(|expr| match expr.clone().unalias() {
            Expr::AggregateFunction(call) => call.params.order_by.is_empty() && BY_ORDER.contains(&call.func.name()),
            _ => false,
        }),
        LogicalPlan::Window(window) => window.window_expr.iter().any(|expr| match expr.clone().unalias() {
            Expr::WindowFunction(call) => call.params.order_by.is_empty(),
            _ => false,
        }),
        LogicalPlan::Unnest(_) => true,
        // DataFusion keeps what is sorted for it.
        LogicalPlan::Limit(limit) => matches!(source(&limit.input), LogicalPlan::Union(_)),
        _ => false,
    };
    let kept = plan.transform_up_with_subqueries(|node| {
        if !goes_by_order(&node) || !is_ordered(node.inputs()[0]) {
            return Ok(Transformed::no(node));
        }
        let input = ordered(LogicalPlan::clone(node.inputs()[0]))?;
        node.with_new_exprs(node.expressions(), vec![input]).map(Transformed::yes)
    })?;
    match source(&kept.data) {
        LogicalPlan::Union(_) => ordered(kept.data),
        _ => Ok(kept.data),
    }
}

/// Nothing over one is pushed below it, unless it only orders rows.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Own {
    pub inputs: Vec<LogicalPlan>,
    /// As `Does` has them.
    pub exprs: Vec<Expr>,
    pub does: Does,
    schema: DFSchemaRef,
}

impl Own {
    pub fn over(does: Does, inputs: Vec<LogicalPlan>, exprs: Vec<Expr>) -> Result<LogicalPlan> {
        let node = Self::new(does, inputs, exprs)?;
        Ok(LogicalPlan::Extension(Extension { node: Arc::new(node) }))
    }

    fn new(does: Does, inputs: Vec<LogicalPlan>, exprs: Vec<Expr>) -> Result<Self> {
        let schema = Arc::new(does.schema(&inputs)?);
        Ok(Self { inputs, exprs, does, schema })
    }

    pub fn of(node: &Extension) -> Option<&Self> {
        node.node.as_any().downcast_ref()
    }

    fn only_orders(&self) -> bool {
        matches!(self.does, Does::Ordered | Does::InTurn)
    }

    /// Those its rows are matched by.
    pub fn keys(&self) -> &[Expr] {
        match &self.does {
            Does::AsOf(join) => &self.exprs[..join.keys()],
            _ => &[],
        }
    }
}

impl PartialOrd for Own {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (self == other).then_some(Ordering::Equal)
    }
}

impl UserDefinedLogicalNodeCore for Own {
    fn name(&self) -> &str {
        self.does.name()
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        self.inputs.iter().collect()
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        self.exprs.clone()
    }

    fn prevent_predicate_push_down_columns(&self) -> HashSet<String> {
        match self.only_orders() {
            true => HashSet::new(),
            false => self.schema.fields().iter().map(|field| field.name().clone()).collect(),
        }
    }

    fn necessary_children_exprs(&self, output: &[usize]) -> Option<Vec<Vec<usize>>> {
        self.only_orders().then(|| vec![output.to_vec()])
    }

    fn supports_limit_pushdown(&self) -> bool {
        // A limit right over a union takes from any side.
        self.does == Does::Ordered
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.does.name())
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        Self::new(self.does.clone(), inputs, exprs)
    }
}

pub struct Planner;

#[async_trait]
impl ExtensionPlanner for Planner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _: &[&LogicalPlan],
        inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        planning: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(node) = node.as_any().downcast_ref::<Own>() else {
            return Ok(None);
        };
        let plan = |expr: &Expr, over: &DFSchema| planner.create_physical_expr(expr, over, session, planning);
        let exprs = match (&node.does, &node.inputs[..]) {
            (Does::AsOf(join), [left, right]) => join.plan(&node.exprs, left.schema(), right.schema(), plan)?,
            _ => Vec::new(),
        };
        let run = Run::new(node.does.clone(), inputs.to_vec(), exprs, Arc::clone(node.schema.inner()));
        Ok(Some(Arc::new(run)))
    }
}

/// Gives one partition.
#[derive(Debug)]
struct Run {
    does: Does,
    inputs: Vec<Arc<dyn ExecutionPlan>>,
    /// The order each input's rows are in, which is to stay.
    orders: Vec<Option<OrderingRequirements>>,
    exprs: Vec<Arc<dyn PhysicalExpr>>,
    memory: Arc<ClientMemory>,
    properties: Arc<PlanProperties>,
}

impl Run {
    fn new(
        does: Does,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        exprs: Vec<Arc<dyn PhysicalExpr>>,
        schema: SchemaRef,
    ) -> Self {
        let order = |input: &Arc<dyn ExecutionPlan>| match does {
            // One that all sides have would merge them.
            Does::InTurn => None,
            _ => input.output_ordering().cloned().map(OrderingRequirements::from),
        };
        let orders = inputs.iter().map(order).collect();
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        Self { does, inputs, orders, exprs, memory: context::memory(), properties: Arc::new(properties) }
    }
}

impl DisplayAs for Run {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.does.name())
    }
}

/// The rows of each partition of `input` after those of the one before.
fn in_order(input: &Arc<dyn ExecutionPlan>, task: &Arc<TaskContext>) -> Result<Batches> {
    let partitions = 0..input.output_partitioning().partition_count();
    let partitions = partitions.map(|at| input.execute(at, Arc::clone(task))).collect::<Result<Vec<_>>>()?;
    Ok(futures::stream::iter(partitions)
        .flatten()
        .try_filter(|batch| futures::future::ready(batch.num_rows() > 0))
        .boxed())
}

impl ExecutionPlan for Run {
    fn name(&self) -> &str {
        self.does.name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        let of = |order: &Option<OrderingRequirements>| match order {
            Some(_) => Distribution::SinglePartition,
            None => Distribution::UnspecifiedDistribution,
        };
        InputDistributionRequirements::new(self.orders.iter().map(of).collect())
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        self.orders.clone()
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false; self.inputs.len()]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.inputs.iter().collect()
    }

    fn with_new_children(self: Arc<Self>, inputs: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            does: self.does.clone(),
            inputs,
            orders: self.orders.clone(),
            exprs: self.exprs.clone(),
            memory: Arc::clone(&self.memory),
            properties: Arc::clone(&self.properties),
        }))
    }

    fn execute(&self, _: usize, task: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let inputs = self.inputs.iter().map(|input| in_order(input, &task)).collect::<Result<Vec<_>>>()?;
        let schema = self.schema();
        let memory = Arc::clone(&self.memory);
        let rows = match (&self.does, <[Batches; 2]>::try_from(inputs)) {
            (Does::Positional, Ok([left, right])) => {
                let width = self.inputs[0].schema().fields().len();
                positional::paired(left, right, width, Arc::clone(&schema))
            }
            (Does::AsOf(join), Ok([left, right])) => {
                let sides = [self.inputs[0].schema(), self.inputs[1].schema()];
                join.matched((left, right), sides, self.exprs.clone(), Arc::clone(&schema), memory)
            }
            (Does::Ordered | Does::InTurn, Err(mut one)) if one.len() == 1 => one.remove(0),
            (Does::Sample(sample), Err(mut one)) if one.len() == 1 => sample.sampled(one.remove(0), memory),
            (Does::Pivot(pivot), Err(mut one)) if one.len() == 1 => {
                let (pivot, schema) = (pivot.clone(), Arc::clone(&schema));
                one.remove(0).map(move |batch| pivot.pivoted(&batch?, &schema)).boxed()
            }
            (does, _) => return internal_err!("a {} of other inputs", does.name()),
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)))
    }

    fn apply_expressions(
        &self,
        each: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        for expr in &self.exprs {
            if each(expr)? == TreeNodeRecursion::Stop {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    }
}
