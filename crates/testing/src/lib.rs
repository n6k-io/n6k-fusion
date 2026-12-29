//! For tests only: a client of a `Connection`, plans no real client sends, and a provider to aim them at.

pub mod client;
pub mod contract;
pub mod memory;
pub mod plans;
pub mod suite;
pub mod wrapped;

use std::sync::Arc;
use std::time::Duration;

use n6k_fusion_common::memory::ServerMemory;
use n6k_fusion_protocol::provider::Provider;
use n6k_fusion_serving::event::Events;
use n6k_fusion_serving::served::Served;

/// `crates/py` gives its workers as much.
const WORKER_STACK: usize = 64 * 1024 * 1024;
/// A main thread's, where Python hands frames to `Connection::receive`; a test's own is 2 MiB.
const CALLER_STACK: usize = 8 * 1024 * 1024;

pub fn run<T: Send>(test: impl Future<Output = T> + Send) -> T {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    let runtime = runtime.worker_threads(2).enable_all().thread_stack_size(WORKER_STACK).build().unwrap();
    run_on(&runtime, CALLER_STACK, test)
}

/// On one thread, whose clock only moves once all there is to do waits for it. Not for what waits for a socket: the clock
/// does not wait for that.
pub fn run_paused<T: Send>(test: impl Future<Output = T> + Send) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
    run_on(&runtime, WORKER_STACK, test)
}

fn run_on<T: Send>(runtime: &tokio::runtime::Runtime, stack: usize, test: impl Future<Output = T> + Send) -> T {
    std::thread::scope(|scope| {
        let caller = std::thread::Builder::new().stack_size(stack);
        let test = caller.spawn_scoped(scope, || runtime.block_on(test)).unwrap().join();
        test.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    })
}

pub fn serving<const N: usize>(databases: [(&str, Arc<dyn Provider>); N]) -> Arc<Served> {
    serving_within(ServerMemory::default(), databases)
}

pub fn serving_within<const N: usize>(memory: ServerMemory, databases: [(&str, Arc<dyn Provider>); N]) -> Arc<Served> {
    serving_until_idle(memory, None, databases)
}

pub fn serving_until_idle<const N: usize>(
    memory: ServerMemory,
    idle_timeout: Option<Duration>,
    databases: [(&str, Arc<dyn Provider>); N],
) -> Arc<Served> {
    serving_by(Served::within(memory, idle_timeout, Events::default()), databases)
}

/// `databases`, served by `served`, which has none.
pub fn serving_by<const N: usize>(served: Served, databases: [(&str, Arc<dyn Provider>); N]) -> Arc<Served> {
    for (name, database) in databases {
        let entry = served.add(name, Vec::new()).unwrap();
        served.finish_opening(name, &entry, database);
    }
    Arc::new(served)
}

/// Only what hangs takes this long. No test may pass or fail by how fast it runs.
pub const HANGS: Duration = Duration::from_secs(120);

/// For what the test has already caused: `while !is_so { waiting.on("why it is not").await }`.
pub struct Waiting(tokio::time::Instant);

impl Waiting {
    pub fn begin() -> Self {
        Self(tokio::time::Instant::now())
    }

    /// `why` is what is wrong if it hangs.
    pub async fn on(&self, why: &str) {
        assert!(self.0.elapsed() < HANGS, "{why}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Once nothing is counted any more.
pub async fn assert_memory_released(served: &Served) {
    let waiting = Waiting::begin();
    while served.memory.used() > 0 {
        waiting.on("bytes are still counted").await;
    }
}
