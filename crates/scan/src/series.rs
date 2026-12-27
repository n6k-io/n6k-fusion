//! `unnest(generate_series(a, b))`, whose rows are given as they are asked for: a list of them would be held whole.

use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use async_trait::async_trait;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch, UInt32Array};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DFSchema, DFSchemaRef};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNode, UserDefinedLogicalNodeCore};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning, PhysicalExpr, PlanProperties,
};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_protocol::extension;

use crate::error::{self, ErrorKind};

/// The most rows one gives.
pub const MOST: usize = 1_000_000;
const BATCH_ROWS: usize = 2048;

fn internal(what: &str) -> DataFusionError {
    DataFusionError::Internal(what.to_owned())
}

/// As `extension::Series` says.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Series {
    pub input: LogicalPlan,
    pub says: extension::Series,
    schema: DFSchemaRef,
}

impl PartialOrd for Series {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (&self.input, &self.says).partial_cmp(&(&other.input, &other.says)).filter(|of| of.is_ne() || self == other)
    }
}

impl Series {
    pub fn over(input: LogicalPlan, says: extension::Series) -> Result<LogicalPlan> {
        let of = input.schema();
        let last = of.fields().len().checked_sub(2).filter(|last| says.at < *last);
        let last = last.ok_or_else(|| error::of(ErrorKind::Invalid, "a series lacks the columns it is between"))?;
        if [says.at, last, last + 1].iter().any(|at| *of.field(*at).data_type() != DataType::Int64) {
            return Err(error::of(ErrorKind::Invalid, "a series is between two BIGINT, by a third"));
        }
        let fields = of.iter().take(last).enumerate().map(|(at, (qualifier, field))| {
            let number = || Arc::new(Field::new(field.name(), DataType::Int64, true));
            (qualifier.cloned(), if at == says.at { number() } else { Arc::clone(field) })
        });
        let schema = Arc::new(DFSchema::new_with_metadata(fields.collect(), of.metadata().clone())?);
        Ok(LogicalPlan::Extension(Extension { node: Arc::new(Self { input, says, schema }) }))
    }

    pub fn of(node: &Extension) -> Option<&Self> {
        node.node.as_any().downcast_ref()
    }
}

impl UserDefinedLogicalNodeCore for Series {
    /// As a plan names it, which is taken from here.
    fn name(&self) -> &str {
        extension::SERIES
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Series: {}", self.says.at)
    }

    fn with_exprs_and_inputs(&self, _: Vec<Expr>, mut inputs: Vec<LogicalPlan>) -> Result<Self> {
        match (inputs.pop(), inputs.is_empty()) {
            (Some(input), true) => Ok(Self { input, says: self.says.clone(), schema: Arc::clone(&self.schema) }),
            _ => Err(internal("a series has one input")),
        }
    }
}

pub struct Planner;

#[async_trait]
impl ExtensionPlanner for Planner {
    async fn plan_extension(
        &self,
        _: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _: &[&LogicalPlan],
        inputs: &[Arc<dyn ExecutionPlan>],
        _: &dyn Session,
        _: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(node) = node.as_any().downcast_ref::<Series>() else {
            return Ok(None);
        };
        let [input] = inputs else {
            return Err(internal("a series has one input"));
        };
        let schema = Arc::clone(node.schema.inner());
        Ok(Some(Arc::new(Numbers::new(Arc::clone(input), node.says.clone(), schema))))
    }
}

#[derive(Debug)]
struct Numbers {
    input: Arc<dyn ExecutionPlan>,
    says: extension::Series,
    properties: Arc<PlanProperties>,
    /// Of every partition.
    given: Arc<AtomicUsize>,
}

impl Numbers {
    fn new(input: Arc<dyn ExecutionPlan>, says: extension::Series, schema: SchemaRef) -> Self {
        let partitions = Partitioning::UnknownPartitioning(input.output_partitioning().partition_count());
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema),
            partitions,
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Self { input, says, properties: Arc::new(properties), given: Arc::default() }
    }
}

impl DisplayAs for Numbers {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Series")
    }
}

/// The numbers a row has yet to give.
#[derive(Clone, Copy)]
struct Counting {
    next: i64,
    step: i64,
    /// One or more.
    left: usize,
}

/// How many numbers there are from `from` to `to`.
fn count(from: i64, to: i64, step: i64, inclusive: bool) -> usize {
    let (span, step) = (i128::from(to) - i128::from(from), i128::from(step));
    let is_away = span != 0 && (span < 0) != (step < 0);
    if step == 0 || is_away || (span == 0 && !inclusive) {
        return 0;
    }
    let reached = span.abs() - i128::from(!inclusive);
    usize::try_from(reached / step.abs() + 1).unwrap_or(usize::MAX)
}

/// What is left to give of one batch.
struct Left {
    batch: RecordBatch,
    says: extension::Series,
    schema: SchemaRef,
    given: Arc<AtomicUsize>,
    row: usize,
    /// Of `row`, once it has begun.
    numbers: Option<Counting>,
}

impl Left {
    fn begin(&self, of: [&Int64Array; 3]) -> Result<Option<Counting>> {
        if of.iter().any(|of| of.is_null(self.row)) {
            return Ok(None);
        }
        let [from, to, step] = of.map(|of| of.value(self.row));
        let count = count(from, to, step, self.says.inclusive);
        if count == 0 {
            return Ok(None);
        }
        let before = self.given.fetch_add(count.min(MOST + 1), Relaxed);
        if before.saturating_add(count) > MOST {
            return Err(error::of(ErrorKind::OutOfRange, format!("a series gives more than {MOST} rows")));
        }
        Ok(Some(Counting { next: from, step, left: count }))
    }

    fn some(&mut self) -> Result<Option<RecordBatch>> {
        let number = |at: usize| {
            let column = self.batch.column(at).as_primitive_opt::<Int64Type>().cloned();
            column.ok_or_else(|| internal("a series is between two BIGINT"))
        };
        let given = self.batch.num_columns() - 2;
        let (from, to, step) = (number(self.says.at)?, number(given)?, number(given + 1)?);
        let (mut rows, mut numbers) = (Vec::new(), Vec::new());
        while numbers.len() < BATCH_ROWS && self.row < self.batch.num_rows() {
            if self.numbers.is_none() {
                self.numbers = self.begin([&from, &to, &step])?;
            }
            let Some(Counting { next, step, left }) = self.numbers else {
                self.row += 1;
                continue;
            };
            rows.push(u32::try_from(self.row).map_err(|_| internal("a batch is too long"))?);
            numbers.push(next);
            self.numbers = (left > 1).then(|| Counting { next: next + step, step, left: left - 1 });
            self.row += usize::from(self.numbers.is_none());
        }
        if numbers.is_empty() {
            return Ok(None);
        }
        let (rows, numbers) = (UInt32Array::from(rows), Arc::new(Int64Array::from(numbers)) as ArrayRef);
        let columns = self.batch.columns()[..given].iter().enumerate();
        let columns = columns
            .map(|(at, column)| Ok(if at == self.says.at { Arc::clone(&numbers) } else { take(column, &rows, None)? }));
        Ok(Some(RecordBatch::try_new(Arc::clone(&self.schema), columns.collect::<Result<_>>()?)?))
    }
}

impl ExecutionPlan for Numbers {
    fn name(&self) -> &str {
        "Series"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(self: Arc<Self>, mut children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        match (children.pop(), children.is_empty()) {
            (Some(input), true) => Ok(Arc::new(Self::new(input, self.says.clone(), self.schema()))),
            _ => Err(internal("a series has one input")),
        }
    }

    fn execute(&self, partition: usize, task: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let (says, schema, given) = (self.says.clone(), self.schema(), Arc::clone(&self.given));
        let rows = self.input.execute(partition, task)?.map_ok(move |batch| {
            let (says, schema, given) = (says.clone(), Arc::clone(&schema), Arc::clone(&given));
            let left = Left { batch, says, schema, given, row: 0, numbers: None };
            futures::stream::try_unfold(left, |mut left| async move { Ok(left.some()?.map(|batch| (batch, left))) })
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema(), rows.try_flatten().boxed())))
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
}
