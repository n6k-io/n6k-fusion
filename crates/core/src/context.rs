//! A connection's context: named values its host gave it (who the client is), for `$name` in
//! grants and for the callbacks its statements run.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;

use datafusion::common::ScalarValue;
use tokio::task::JoinError;

pub type Context = Arc<BTreeMap<String, ScalarValue>>;

tokio::task_local! {
    static TASK: Context;
}

thread_local! {
    static THREAD: RefCell<Option<Context>> = const { RefCell::new(None) };
}

/// The context of the statement running here: on its task, or in blocking work it started.
pub fn current() -> Option<Context> {
    THREAD.with(|t| t.borrow().clone()).or_else(|| TASK.try_with(Arc::clone).ok())
}

/// Runs `work` (a connection's statement, commit or request) with `context` current.
pub fn scope<F: Future>(context: Context, work: F) -> impl Future<Output = F::Output> {
    TASK.scope(context, work)
}

/// `spawn_blocking`, with the current context still current inside `work`.
pub async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Result<T, JoinError> {
    let context = current();
    tokio::task::spawn_blocking(move || {
        THREAD.with(|t| *t.borrow_mut() = context);
        let out = work();
        THREAD.with(|t| *t.borrow_mut() = None);
        out
    })
    .await
}
