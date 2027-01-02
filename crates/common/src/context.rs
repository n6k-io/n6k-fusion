//! What a connection's work runs with: its context, which is named values its host gave it (who the client is), for
//! `$name` in grants and for the callbacks its statements run; and the memory it may use.

use std::any::Any;
use std::cell::RefCell;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;

use n6k_fusion_protocol::provider;
use tokio::task::JoinError;

use crate::clock::Clock;
use crate::memory::ClientMemory;

pub type Context = Arc<provider::Context>;

/// Which clients something is there for.
pub trait Include: Send + Sync {
    fn allows(&self, context: &Context) -> bool;
}

#[derive(Clone, Debug)]
pub struct Scope {
    pub context: Context,
    pub memory: Arc<ClientMemory>,
    /// How many parts a query is split into to run side by side; `None` for one a core.
    pub query_cores: Option<NonZeroUsize>,
    /// Of the one statement this is for.
    pub clock: Arc<Clock>,
    /// What the host keeps for the connection.
    pub kept: Option<Arc<dyn Any + Send + Sync>>,
}

impl Default for Scope {
    fn default() -> Self {
        let memory = Arc::new(ClientMemory::unlimited());
        Self { context: Context::default(), memory, query_cores: None, clock: Arc::default(), kept: None }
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
pub fn memory() -> Arc<ClientMemory> {
    current().unwrap_or_default().memory
}

/// Without a limit where no statement runs.
pub fn clock() -> Arc<Clock> {
    current().unwrap_or_default().clock
}

/// Runs `work` (a connection's statement, commit or request) with `scope` current.
pub fn scope<F: Future>(scope: Scope, work: F) -> impl Future<Output = F::Output> {
    TASK.scope(scope, work)
}

/// The thread's scope once this is dropped.
struct Before(Option<Scope>);

impl Drop for Before {
    fn drop(&mut self) {
        THREAD.with(|t| *t.borrow_mut() = self.0.take());
    }
}

/// Runs `work`, whose rows are for no one client, outside the limits of the one it runs for.
pub fn outside_limits<T>(work: impl FnOnce() -> T) -> T {
    let memory = Scope::default().memory;
    let scope = Scope { memory, ..current().unwrap_or_default() };
    let _before = Before(THREAD.with(|t| t.borrow_mut().replace(scope)));
    work()
}

/// `spawn_blocking`, with what is current still current inside `work`.
pub async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Result<T, JoinError> {
    let scope = current();
    tokio::task::spawn_blocking(move || {
        let _none = Before(None);
        THREAD.with(|t| *t.borrow_mut() = scope);
        work()
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn panic_in_blocking_work_leaves_no_scope() {
        let runtime = tokio::runtime::Builder::new_multi_thread().max_blocking_threads(1).build().unwrap();
        runtime.block_on(async {
            let of_client = Scope { kept: Some(Arc::new("a client")), ..Scope::default() };
            scope(of_client, blocking(|| panic!("a bug"))).await.unwrap_err();
            assert!(tokio::task::spawn_blocking(|| current().is_none()).await.unwrap());
        });
    }
}
