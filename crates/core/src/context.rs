//! What a connection's work runs with: its context, which is named values its host gave it (who the client is), for
//! `$name` in grants and for the callbacks its statements run; and the memory it may use.

use std::any::Any;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use tokio::task::JoinError;

pub type Context = Arc<BTreeMap<String, ScalarValue>>;

#[derive(Clone, Debug)]
pub struct Scope {
    pub context: Context,
    pub memory: Arc<dyn MemoryPool>,
    /// What the host keeps for the connection.
    pub kept: Option<Arc<dyn Any + Send + Sync>>,
}

impl Default for Scope {
    fn default() -> Self {
        Self { context: Context::default(), memory: Arc::new(UnboundedMemoryPool::default()), kept: None }
    }
}

tokio::task_local! {
    static TASK: Scope;
}

thread_local! {
    static THREAD: RefCell<Option<Scope>> = const { RefCell::new(None) };
}

/// That of the statement running here: on its task, or in blocking work it started.
pub fn current() -> Option<Scope> {
    THREAD.with(|t| t.borrow().clone()).or_else(|| TASK.try_with(Scope::clone).ok())
}

/// Without a limit where no connection's work runs.
pub fn memory() -> Arc<dyn MemoryPool> {
    current().unwrap_or_default().memory
}

/// Runs `work` (a connection's statement, commit or request) with `scope` current.
pub fn scope<F: Future>(scope: Scope, work: F) -> impl Future<Output = F::Output> {
    TASK.scope(scope, work)
}

/// Runs `work`, whose rows are for no one client, outside the limits of the one it runs for.
pub fn outside_limits<T>(work: impl FnOnce() -> T) -> T {
    struct Before(Option<Scope>);
    impl Drop for Before {
        fn drop(&mut self) {
            THREAD.with(|t| *t.borrow_mut() = self.0.take());
        }
    }
    let memory = Scope::default().memory;
    let scope = Scope { memory, ..current().unwrap_or_default() };
    let _before = Before(THREAD.with(|t| t.borrow_mut().replace(scope)));
    work()
}

/// `spawn_blocking`, with what is current still current inside `work`.
pub async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Result<T, JoinError> {
    let scope = current();
    tokio::task::spawn_blocking(move || {
        THREAD.with(|t| *t.borrow_mut() = scope);
        let out = work();
        THREAD.with(|t| *t.borrow_mut() = None);
        out
    })
    .await
}
