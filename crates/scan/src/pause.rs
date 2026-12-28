//! A query is stopped only where it pauses. DataFusion's do as they read rows, and a join of few that are many pairs reads
//! none for as long as it runs.

use std::any::Any;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::task::{Context, Poll, ready};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::joins::NestedLoopJoinExec;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, PlanProperties};
use futures::{Stream, StreamExt};

/// How many batches an operator gives between its pauses.
const BATCHES: usize = 16;
/// About how many pairs of rows a nested loop join tries between its pauses: it goes through all of its first side for
/// each batch of its second.
const PAIRS: usize = 1 << 24;
/// The fewest rows such a batch is cut into, which is slower the fewer they are.
const FEWEST: usize = 200;

/// Lets whoever runs this stop it, or run something else.
pub fn pause() -> impl Future<Output = ()> {
    let mut is_paused = false;
    futures::future::poll_fn(move |context| {
        if std::mem::replace(&mut is_paused, true) {
            return Poll::Ready(());
        }
        context.waker().wake_by_ref();
        Poll::Pending
    })
}

/// Has every operator pause. After the other rules: they know operators by their types.
#[derive(Debug)]
pub struct Pauses {
    pairs: usize,
}

impl Default for Pauses {
    fn default() -> Self {
        Self { pairs: PAIRS }
    }
}

impl PhysicalOptimizerRule for Pauses {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let node = match (node.as_ref() as &dyn Any).is::<NestedLoopJoinExec>() {
                true => {
                    let [first, second] = node.children()[..] else { return Err(internal("a join has two inputs")) };
                    let rows = Arc::new(AtomicUsize::new(0));
                    let first = Pausing::over(first, BATCHES, Does::Count(Arc::clone(&rows)));
                    let second = Pausing::over(second, 1, Does::Cut { first: rows, pairs: self.pairs });
                    let options = ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep);
                    Arc::clone(&node).replace_children(vec![first, second], options)?
                }
                false => node,
            };
            Ok(Transformed::yes(Pausing::over(&node, BATCHES, Does::Nothing)))
        })
        .map(|plan| plan.data)
    }

    fn name(&self) -> &str {
        "pauses"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn internal(what: &str) -> DataFusionError {
    DataFusionError::Internal(what.to_owned())
}

#[derive(Clone, Debug)]
enum Does {
    Nothing,
    /// Counts its rows, those of the first side of a join.
    Count(Arc<AtomicUsize>),
    /// Cuts its batches so that each, with every row of the first side, is about so many pairs.
    Cut {
        first: Arc<AtomicUsize>,
        pairs: usize,
    },
}

/// Its input, with a pause after each `batches`.
#[derive(Debug)]
struct Pausing {
    input: Arc<dyn ExecutionPlan>,
    batches: usize,
    does: Does,
}

impl Pausing {
    fn over(input: &Arc<dyn ExecutionPlan>, batches: usize, does: Does) -> Arc<dyn ExecutionPlan> {
        Arc::new(Self { input: Arc::clone(input), batches, does })
    }
}

impl DisplayAs for Pausing {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Pausing")
    }
}

impl ExecutionPlan for Pausing {
    fn name(&self) -> &str {
        "Pausing"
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
            (Some(input), true) => Ok(Self::over(&input, self.batches, self.does.clone())),
            _ => Err(internal("Pausing has one input")),
        }
    }

    fn execute(&self, partition: usize, task: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, task)?;
        Ok(Box::pin(Paused { input, batches: self.batches, does: self.does.clone(), given: 0, left: None }))
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
}

struct Paused {
    input: SendableRecordBatchStream,
    batches: usize,
    does: Does,
    /// Since the last pause.
    given: usize,
    left: Option<RecordBatch>,
}

impl Stream for Paused {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.given >= self.batches {
            self.given = 0;
            context.waker().wake_by_ref();
            return Poll::Pending;
        }
        let batch = match self.left.take() {
            Some(left) => left,
            None => match ready!(self.input.poll_next_unpin(context)) {
                Some(Ok(batch)) => batch,
                end => return Poll::Ready(end),
            },
        };
        self.given += 1;
        let most = match &self.does {
            Does::Nothing => usize::MAX,
            Does::Count(rows) => {
                rows.fetch_add(batch.num_rows(), Relaxed);
                usize::MAX
            }
            Does::Cut { first, pairs } => (pairs / first.load(Relaxed).max(1)).max(FEWEST),
        };
        if batch.num_rows() <= most {
            return Poll::Ready(Some(Ok(batch)));
        }
        self.left = Some(batch.slice(most, batch.num_rows() - most));
        Poll::Ready(Some(Ok(batch.slice(0, most))))
    }
}

impl RecordBatchStream for Paused {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }
}

#[cfg(test)]
mod tests {
    use std::task::Waker;

    use datafusion::arrow::array::Int64Array;
    use datafusion::datasource::MemTable;
    use datafusion::prelude::{SessionConfig, SessionContext};

    use super::*;

    /// How often `sql` pauses, over a table of `rows` numbers, where a nested loop join is to after `pairs`.
    fn pauses(sql: &str, rows: i64, pairs: usize) -> usize {
        let ids = Arc::new(Int64Array::from_iter_values(0..rows));
        let batch = RecordBatch::try_from_iter([("id", ids as _)]).unwrap();
        let table = MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap();
        let context =
            SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1).with_batch_size(2_048));
        context.register_table("t", Arc::new(table)).unwrap();
        let planned = futures::executor::block_on(async { context.sql(sql).await?.create_physical_plan().await });
        let plan = Pauses { pairs }.optimize(planned.unwrap(), &ConfigOptions::default()).unwrap();
        let mut given = plan.execute(0, context.task_ctx()).unwrap();
        let mut task = Context::from_waker(Waker::noop());
        let mut pauses = 0;
        loop {
            match given.poll_next_unpin(&mut task) {
                Poll::Ready(Some(batch)) => drop(batch.unwrap()),
                Poll::Ready(None) => return pauses,
                Poll::Pending => pauses += 1,
            }
        }
    }

    #[test]
    fn a_join_pauses_more_the_more_it_does() {
        for sql in [
            "SELECT count(*) FROM t a JOIN t b ON a.id < b.id",
            "SELECT count(*) FROM t a JOIN t b ON a.id + b.id = -1",
            "SELECT count(*) FROM t a CROSS JOIN t b WHERE a.id * b.id = -1",
            "SELECT count(*) FROM (SELECT id, 1 AS k FROM t) a JOIN (SELECT id, 1 AS k FROM t) b ON a.k = b.k",
        ] {
            let (few, many) = (pauses(sql, 1_000, 200_000), pauses(sql, 4_000, 200_000));
            assert!(few >= 4 && many >= 3 * few, "{sql}: {few}, then {many}");
        }
    }

    #[test]
    fn queries_have_pauses() {
        let state = crate::state().unwrap();
        assert_eq!(state.physical_optimizers().last().map(|rule| rule.name()), Some("pauses"));
    }
}
