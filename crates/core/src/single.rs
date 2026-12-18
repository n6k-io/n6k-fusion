//! DuckDB's single join, which DataFusion has not: a left join in which no left row may meet more than one right row,
//! as no subquery used as a value may return more than one.

use std::collections::HashSet;
use std::fmt;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::array::{AsArray, BooleanArray};
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::UInt64Type;
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Column, DFSchemaRef};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNode, UserDefinedLogicalNodeCore};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, PlanProperties};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use futures::StreamExt;

use crate::error::{ErrorKind, ProviderError};

const MANY: &str = "More than one row returned by a subquery used as an expression - scalar subqueries can only return a \
                    single row.";

/// Its input, a left join whose left rows `row` numbers: an error once a number comes again, or with `any`, without the
/// rows whose number has come before.
#[derive(Debug, PartialEq, Eq, Hash, PartialOrd)]
pub struct AtMostOne {
    pub input: LogicalPlan,
    pub row: Column,
    pub any: bool,
}

impl AtMostOne {
    pub fn over(input: LogicalPlan, row: Column, any: bool) -> LogicalPlan {
        LogicalPlan::Extension(Extension { node: Arc::new(Self { input, row, any }) })
    }

    pub fn of(node: &Extension) -> Option<&Self> {
        node.node.as_any().downcast_ref()
    }
}

impl UserDefinedLogicalNodeCore for AtMostOne {
    fn name(&self) -> &str {
        "AtMostOne"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![Expr::Column(self.row.clone())]
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "AtMostOne: {}{}", self.row, if self.any { ", any" } else { "" })
    }

    fn with_exprs_and_inputs(&self, mut exprs: Vec<Expr>, mut inputs: Vec<LogicalPlan>) -> Result<Self> {
        match (exprs.pop(), inputs.pop(), exprs.is_empty() && inputs.is_empty()) {
            (Some(Expr::Column(row)), Some(input), true) => Ok(Self { input, row, any: self.any }),
            _ => Err(DataFusionError::Internal("AtMostOne has one input, and one column".to_owned())),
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
        let Some(node) = node.as_any().downcast_ref::<AtMostOne>() else {
            return Ok(None);
        };
        let [input] = inputs else {
            return Err(DataFusionError::Internal("AtMostOne has one input".to_owned()));
        };
        let row = node.input.schema().index_of_column(&node.row)?;
        Ok(Some(Arc::new(OneEach { input: Arc::clone(input), row, any: node.any, seen: Arc::default() })))
    }
}

#[derive(Debug)]
struct OneEach {
    input: Arc<dyn ExecutionPlan>,
    row: usize,
    any: bool,
    /// Of every partition.
    seen: Arc<Mutex<HashSet<u64>>>,
}

impl DisplayAs for OneEach {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AtMostOne")
    }
}

impl ExecutionPlan for OneEach {
    fn name(&self) -> &str {
        "AtMostOne"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(self: Arc<Self>, mut children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        match (children.pop(), children.is_empty()) {
            (Some(input), true) => Ok(Arc::new(Self { input, row: self.row, any: self.any, seen: Arc::default() })),
            _ => Err(DataFusionError::Internal("AtMostOne has one input".to_owned())),
        }
    }

    fn execute(&self, partition: usize, task: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let (row, any, seen) = (self.row, self.any, Arc::clone(&self.seen));
        let rows = self.input.execute(partition, task)?.map(move |batch| {
            let batch = batch?;
            let numbers = batch
                .column(row)
                .as_primitive_opt::<UInt64Type>()
                .ok_or_else(|| DataFusionError::Internal("AtMostOne numbers rows as UInt64".to_owned()))?;
            let mut seen = seen.lock().expect("seen lock poisoned");
            let first: BooleanArray =
                numbers.iter().map(|number| Some(number.is_none_or(|n| seen.insert(n)))).collect();
            if first.true_count() == batch.num_rows() {
                return Ok(batch);
            }
            if !any {
                return Err(ProviderError::of(ErrorKind::Other, MANY));
            }
            Ok(filter_record_batch(&batch, &first)?)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema(), rows)))
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
}
