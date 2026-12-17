//! Client transactions, and the end of those the server has waited on for too long.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use datafusion::execution::memory_pool::MemoryReservation;
use n6k_fusion_core::transaction::Transactions;
use tokio::runtime::Handle;
use tokio::task::AbortHandle;

use crate::error::LinkError;
use crate::event::{Ending, Outcome, TransactionLog};
use crate::stream::{LinkOut, link_end};

/// Frames a client has sent part of, by stream.
pub type Partial = Arc<Mutex<HashMap<i64, (Vec<u8>, MemoryReservation)>>>;

/// What ending a link takes.
pub struct OpenLink {
    pub outbound: LinkOut,
    pub partial: Partial,
    pub running: Option<AbortHandle>,
}

struct Activity {
    /// How many things the server does for it. With none, the next move is the client's.
    busy: usize,
    /// When `busy` was last more than none.
    since: Instant,
    over: bool,
}

/// One client transaction: links the client gives the same `txn` share it.
pub struct ClientTransaction {
    pub transactions: Arc<Transactions>,
    pub log: TransactionLog,
    activity: Mutex<Activity>,
    /// How many of its links commit.
    commits: Mutex<usize>,
    links: Mutex<HashMap<(i64, i64), OpenLink>>,
}

impl Default for ClientTransaction {
    fn default() -> Self {
        Self {
            transactions: Arc::default(),
            log: TransactionLog::default(),
            activity: Mutex::new(Activity { busy: 0, since: Instant::now(), over: false }),
            commits: Mutex::default(),
            links: Mutex::default(),
        }
    }
}

/// While it lives, the server is at work.
pub struct Busy(Arc<ClientTransaction>);

impl Drop for Busy {
    fn drop(&mut self) {
        self.0.rest();
    }
}

/// While it lives, the transaction cannot be rolled back from elsewhere.
pub struct Committing(Arc<ClientTransaction>);

impl Drop for Committing {
    fn drop(&mut self) {
        *self.0.commits() -= 1;
    }
}

struct Paused<'a>(&'a ClientTransaction);

impl Drop for Paused<'_> {
    fn drop(&mut self) {
        self.0.activity().busy += 1;
    }
}

impl ClientTransaction {
    fn activity(&self) -> MutexGuard<'_, Activity> {
        self.activity.lock().expect("activity lock poisoned")
    }

    pub fn links(&self) -> MutexGuard<'_, HashMap<(i64, i64), OpenLink>> {
        self.links.lock().expect("links lock poisoned")
    }

    fn commits(&self) -> MutexGuard<'_, usize> {
        self.commits.lock().expect("commits lock poisoned")
    }

    pub fn begin_commit(self: &Arc<Self>) -> Committing {
        *self.commits() += 1;
        Committing(Arc::clone(self))
    }

    pub fn roll_back_unless_committing(&self, ending: Ending) {
        let commits = self.commits();
        if *commits == 0 {
            self.log.end(ending);
            self.transactions.roll_back();
        }
    }

    /// An error once the transaction has been ended for being idle.
    pub fn begin_work(self: &Arc<Self>) -> Result<Busy, LinkError> {
        let mut activity = self.activity();
        if activity.over {
            return Err(LinkError::invalid_input("the transaction was idle for too long"));
        }
        activity.busy += 1;
        Ok(Busy(Arc::clone(self)))
    }

    fn rest(&self) {
        let mut activity = self.activity();
        activity.busy -= 1;
        activity.since = Instant::now();
    }

    /// `client`, within `begin_work`, waits for the client to do something, or for other work.
    pub async fn pause_work_for<F: Future>(&self, client: F) -> F::Output {
        self.rest();
        let _resumed = Paused(self);
        client.await
    }

    fn end_if_idle(&self, timeout: Duration) {
        {
            let mut activity = self.activity();
            if activity.over || activity.busy > 0 || activity.since.elapsed() < timeout {
                return;
            }
            activity.over = true;
        }
        self.transactions.roll_back();
        let error = LinkError::idle(timeout);
        self.log.end(Ending::rolled_back(Outcome::Idle, Some(error.message.clone())));
        for ((ns, link), open) in self.links().iter() {
            if let Some(running) = &open.running {
                running.abort();
            }
            open.outbound.end(link_end(*ns, *link, Some(&error)));
            open.partial.lock().expect("partial lock poisoned").clear();
        }
    }
}

/// A connection's transactions, each ended once it has been idle for `timeout`.
pub struct IdleWatcher(Option<Arc<Mutex<Vec<Weak<ClientTransaction>>>>>);

impl IdleWatcher {
    pub fn new(timeout: Option<Duration>, runtime: &Handle) -> Self {
        let Some(timeout) = timeout else {
            return Self(None);
        };
        let watched: Arc<Mutex<Vec<Weak<ClientTransaction>>>> = Arc::default();
        let connection = Arc::downgrade(&watched);
        let pause = (timeout / 10).clamp(Duration::from_millis(5), Duration::from_secs(1));
        runtime.spawn(async move {
            loop {
                tokio::time::sleep(pause).await;
                let Some(watched) = connection.upgrade() else {
                    return;
                };
                let mut open = Vec::new();
                watched.lock().expect("watched lock poisoned").retain(|transaction| {
                    open.extend(transaction.upgrade());
                    transaction.strong_count() > 0
                });
                open.iter().for_each(|transaction| transaction.end_if_idle(timeout));
            }
        });
        Self(Some(watched))
    }

    pub fn add(&self, transaction: &Arc<ClientTransaction>) {
        if let Some(watched) = &self.0 {
            watched.lock().expect("watched lock poisoned").push(Arc::downgrade(transaction));
        }
    }
}
