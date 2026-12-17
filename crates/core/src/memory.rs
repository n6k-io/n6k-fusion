//! What the server may hold for its clients, and for each. DataFusion counts what it sorts, joins and aggregates here,
//! and what else keeps rows counts them itself.

use std::any::Any;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::arrow::array::{Array, ArrayData};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::windows::WindowAggExec;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, PlanProperties};
use futures::StreamExt;

use crate::context;

const MB: usize = 1 << 20;

/// What all of a server's clients share.
#[derive(Debug)]
pub struct ServerMemory {
    limit: usize,
    client_limit: usize,
    used: AtomicUsize,
}

impl Default for ServerMemory {
    fn default() -> Self {
        Self::new(1024 * MB, 256 * MB)
    }
}

impl ServerMemory {
    /// In bytes: for all clients together, and for each.
    pub fn new(limit: usize, client_limit: usize) -> Self {
        Self { limit, client_limit, used: AtomicUsize::new(0) }
    }

    pub fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }
}

/// One connection's: it counts against its own limit, and the server's.
#[derive(Debug)]
pub struct ClientMemory {
    server: Arc<ServerMemory>,
    used: AtomicUsize,
}

impl ClientMemory {
    pub fn new(server: Arc<ServerMemory>) -> Self {
        Self { server, used: AtomicUsize::new(0) }
    }

    pub fn client_limit(&self) -> usize {
        self.server.client_limit
    }
}

impl fmt::Display for ClientMemory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} of {} bytes", self.reserved(), self.client_limit())
    }
}

fn take(used: &AtomicUsize, limit: usize, bytes: usize) -> bool {
    let fits = |now: usize| now.checked_add(bytes).filter(|then| *then <= limit);
    used.fetch_update(Ordering::Relaxed, Ordering::Relaxed, fits).is_ok()
}

fn exhausted(limit: usize, whose: &str) -> DataFusionError {
    let limit = if limit < MB { format!("{limit} bytes") } else { format!("{} MB", limit / MB) };
    DataFusionError::ResourcesExhausted(format!(
        "this needs more than the {limit} of memory {whose}: read or write fewer rows at a time"
    ))
}

impl MemoryPool for ClientMemory {
    fn name(&self) -> &str {
        "n6k client"
    }

    fn grow(&self, _: &MemoryReservation, additional: usize) {
        self.used.fetch_add(additional, Ordering::Relaxed);
        self.server.used.fetch_add(additional, Ordering::Relaxed);
    }

    fn shrink(&self, _: &MemoryReservation, shrink: usize) {
        self.used.fetch_sub(shrink, Ordering::Relaxed);
        self.server.used.fetch_sub(shrink, Ordering::Relaxed);
    }

    fn try_grow(&self, _: &MemoryReservation, additional: usize) -> Result<()> {
        if !take(&self.used, self.client_limit(), additional) {
            return Err(exhausted(self.client_limit(), "one client may use"));
        }
        if !take(&self.server.used, self.server.limit, additional) {
            self.used.fetch_sub(additional, Ordering::Relaxed);
            return Err(exhausted(self.server.limit, "all clients may use together"));
        }
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.client_limit())
    }
}

/// Nothing yet, of the memory of the client whose work runs here.
pub fn reservation(what: &str) -> MemoryReservation {
    MemoryConsumer::new(what).register(&context::memory())
}

/// For a session that runs a client's plan: it counts here, and fails where it would write to disk.
pub fn runtime() -> Result<Arc<RuntimeEnv>> {
    RuntimeEnvBuilder::new()
        .with_memory_pool(context::memory())
        .with_disk_manager_builder(DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled))
        .build_arc()
}

/// Counts rows for as long as it lives: each allocation once, however many batches share it.
#[derive(Debug)]
pub struct RowReservation {
    held: MemoryReservation,
    seen: HashSet<usize>,
    /// Rows that are not this client's to count. Held, so that no other allocation takes the place of one.
    shared: Vec<RecordBatch>,
    /// The allocations of `shared`.
    free: HashSet<usize>,
}

impl Default for RowReservation {
    fn default() -> Self {
        Self { held: reservation("rows"), seen: HashSet::new(), shared: Vec::new(), free: HashSet::new() }
    }
}

impl RowReservation {
    /// Does not count again what `others` do: they must live as long.
    pub fn beside<'a>(others: impl IntoIterator<Item = &'a Arc<RowReservation>>) -> Self {
        let mut beside = Self::default();
        for kept in others {
            beside.seen.extend(&kept.seen);
            beside.free.extend(&kept.free);
            beside.shared.extend(kept.shared.iter().cloned());
        }
        beside
    }

    /// Counts none of `shared`, which the host holds for all clients.
    pub fn sharing(shared: Vec<RecordBatch>) -> Self {
        let mut kept = Self::default();
        for column in shared.iter().flat_map(RecordBatch::columns) {
            kept.mark_seen_returning_new_bytes(&column.to_data());
        }
        kept.free = std::mem::take(&mut kept.seen);
        Self { shared, ..kept }
    }

    pub fn of<'a>(batches: impl IntoIterator<Item = &'a RecordBatch>) -> Result<Self> {
        let mut kept = Self::default();
        batches.into_iter().try_for_each(|batch| kept.add(batch))?;
        Ok(kept)
    }

    pub fn add(&mut self, batch: &RecordBatch) -> Result<()> {
        let bytes = batch.columns().iter().map(|column| self.mark_seen_returning_new_bytes(&column.to_data())).sum();
        self.held.try_grow(bytes)
    }

    /// Those of the rows counted so far that are not `batches` have gone.
    pub fn recount<'a>(&mut self, batches: impl IntoIterator<Item = &'a RecordBatch>) -> Result<()> {
        self.seen.clear();
        let columns = batches.into_iter().flat_map(RecordBatch::columns);
        let bytes = columns.map(|column| self.mark_seen_returning_new_bytes(&column.to_data())).sum();
        self.held.try_resize(bytes)
    }

    fn mark_seen_returning_new_bytes(&mut self, data: &ArrayData) -> usize {
        let nulls = data.nulls().map(|nulls| nulls.buffer());
        let own: usize = data
            .buffers()
            .iter()
            .chain(nulls)
            .map(|buffer| {
                let at = buffer.data_ptr().as_ptr() as usize;
                if !self.free.contains(&at) && self.seen.insert(at) { buffer.capacity() } else { 0 }
            })
            .sum();
        own + data.child_data().iter().map(|child| self.mark_seen_returning_new_bytes(child)).sum::<usize>()
    }
}

/// A window over all of its input keeps that input, which DataFusion does not count.
#[derive(Debug)]
pub struct CountWindows;

impl PhysicalOptimizerRule for CountWindows {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            if !(node.as_ref() as &dyn Any).is::<WindowAggExec>() {
                return Ok(Transformed::no(node));
            }
            let inputs = node.children().into_iter().map(|input| Arc::new(Counted(Arc::clone(input))) as _).collect();
            Ok(Transformed::yes(
                node.replace_children(inputs, ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep))?,
            ))
        })
        .map(|plan| plan.data)
    }

    fn name(&self) -> &str {
        "count_windows"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Its input, counted as kept until all of it has been used.
#[derive(Debug)]
struct Counted(Arc<dyn ExecutionPlan>);

impl DisplayAs for Counted {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Counted")
    }
}

impl ExecutionPlan for Counted {
    fn name(&self) -> &str {
        "Counted"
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
            (Some(input), true) => Ok(Arc::new(Self(input))),
            _ => Err(DataFusionError::Internal("Counted has one input".to_owned())),
        }
    }

    fn execute(&self, partition: usize, task: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let held = MemoryConsumer::new("window").register(task.memory_pool());
        let mut kept = RowReservation { held, ..RowReservation::default() };
        let schema: SchemaRef = self.schema();
        let rows = self.0.execute(partition, task)?.map(move |batch| {
            let batch = batch?;
            kept.add(&batch)?;
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)))
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    fn client(server: &Arc<ServerMemory>) -> MemoryReservation {
        let pool: Arc<dyn MemoryPool> = Arc::new(ClientMemory::new(Arc::clone(server)));
        MemoryConsumer::new("test").register(&pool)
    }

    #[test]
    fn clients_have_a_limit_each_and_one_together() {
        let server = Arc::new(ServerMemory::new(100, 60));
        let (ann, bob) = (client(&server), client(&server));
        ann.try_grow(60).unwrap();
        assert!(ann.try_grow(1).unwrap_err().to_string().contains("one client"));
        assert!(bob.try_grow(41).unwrap_err().to_string().contains("together"));
        bob.try_grow(40).unwrap();
        drop(ann);
        assert_eq!(server.used(), 40);
        bob.try_grow(20).unwrap();
        drop(bob);
        assert_eq!(server.used(), 0);
    }

    fn numbers() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from_iter_values(0..1000))]).unwrap()
    }

    #[test]
    fn shared_rows_are_not_counted() {
        let shared = numbers();
        let mut kept = RowReservation::sharing(vec![shared.clone()]);
        kept.add(&shared.slice(10, 10)).unwrap();
        assert_eq!(kept.held.size(), 0);
        kept.recount([&shared]).unwrap();
        assert_eq!(kept.held.size(), 0);
        let own = numbers();
        kept.recount([&shared, &own]).unwrap();
        assert_eq!(kept.held.size(), RowReservation::of([&own]).unwrap().held.size());
        let mut beside = RowReservation::beside([&Arc::new(kept)]);
        beside.add(&shared).unwrap();
        beside.recount([&shared]).unwrap();
        assert_eq!(beside.held.size(), 0);
    }

    #[test]
    fn rows_that_share_memory_are_counted_once() {
        let whole = numbers();
        let bytes = whole.column(0).to_data().buffers()[0].capacity();
        let first = Arc::new(RowReservation::of([&whole, &whole.slice(0, 10), &whole.slice(500, 10)]).unwrap());
        assert_eq!(first.held.size(), bytes);
        let mut second = RowReservation::beside([&first]);
        second.add(&whole).unwrap();
        assert_eq!(second.held.size(), 0);
        second.recount([&whole]).unwrap();
        assert_eq!(second.held.size(), bytes);
        second.recount([]).unwrap();
        assert_eq!(second.held.size(), 0);
    }
}
