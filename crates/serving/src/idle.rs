//! Client transactions, and the end of those the server has waited on for too long.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use n6k_fusion_core::Core;
use n6k_fusion_protocol::provider::{Change, Error, Provider, Rows, Transaction, Written};
use n6k_fusion_protocol::substrait::proto;
use tokio::runtime::Handle;
use tokio::time::Instant;

use crate::error::LinkError;
use crate::event::{Ending, Outcome, TransactionLog};
use crate::places::{Places, Shared, Wants};

/// What a client transaction is run on.
pub trait OpenLink: Send {
    /// Stops what it runs, and tells the client `why`.
    fn end_idle(&self, why: &LinkError);
}

type Links = HashMap<(i64, i64), Box<dyn OpenLink>>;

struct Activity {
    /// How many things the server does for it. With none, the next move is the client's.
    busy: usize,
    /// When `busy` was last more than none.
    since: Instant,
    over: bool,
}

/// What a client transaction has open; it begins with its first read.
pub struct Open {
    /// Held while it starts to read, and while it writes.
    begun: Arc<tokio::sync::Mutex<Option<Box<dyn Transaction>>>>,
    is_begun: AtomicBool,
    rolled_back: AtomicBool,
    places: Shared,
    runtime: Handle,
}

impl Open {
    fn new(runtime: Handle) -> Self {
        let (is_begun, rolled_back) = (AtomicBool::new(false), AtomicBool::new(false));
        Self { begun: Arc::default(), is_begun, rolled_back, places: Shared::default(), runtime }
    }

    pub fn is_empty(&self) -> bool {
        !self.is_begun.load(Ordering::SeqCst)
    }

    /// An error if a link has rolled back: what others did is gone, so none may go on or commit.
    pub fn ensure_not_rolled_back(&self) -> Result<(), Error> {
        match self.rolled_back.load(Ordering::SeqCst) {
            true => Err(Error::invalid("the transaction was rolled back")),
            false => Ok(()),
        }
    }

    /// For one statement; with `keeps`, until the transaction ends, whose other statements then run on the same.
    pub async fn places(&self, wants: &Wants, keeps: bool) -> Result<Vec<Arc<Places>>, Error> {
        let places = self.places.places(wants, keeps).await?;
        if let Err(error) = self.ensure_not_rolled_back() {
            self.places.end();
            return Err(error);
        }
        Ok(places)
    }

    /// The transaction, begun if it is not yet.
    async fn on<'a>(
        &self,
        begun: &'a mut Option<Box<dyn Transaction>>,
        core: &Core,
    ) -> Result<&'a mut Box<dyn Transaction>, Error> {
        self.ensure_not_rolled_back()?;
        if begun.is_none() {
            *begun = Some(core.begin(false).await?);
            self.is_begun.store(true, Ordering::SeqCst);
        }
        Ok(begun.as_mut().expect("just begun"))
    }

    pub async fn read(&self, core: &Core, plan: proto::Plan) -> Result<Rows, Error> {
        let mut begun = self.begun.lock().await;
        self.on(&mut begun, core).await?.read(plan).await
    }

    /// Its rows are not to wait for the client: another of its links may have to read first.
    pub async fn write(&self, core: &Core, change: Change) -> Result<Written, Error> {
        let mut begun = self.begun.lock().await;
        self.on(&mut begun, core).await?.write(change).await
    }

    pub async fn commit(&self) -> Result<(), Error> {
        let (begun, _places) = {
            let mut begun = self.begun.lock().await;
            self.ensure_not_rolled_back()?;
            self.is_begun.store(false, Ordering::SeqCst);
            (begun.take(), self.places.end())
        };
        // Its other links may read meanwhile.
        match begun {
            Some(transaction) => transaction.commit().await,
            None => Ok(()),
        }
    }

    /// Soon: once nothing of it starts to read.
    pub fn roll_back(&self) {
        self.rolled_back.store(true, Ordering::SeqCst);
        let places = self.places.end();
        if self.is_begun.swap(false, Ordering::SeqCst) {
            let begun = Arc::clone(&self.begun);
            self.runtime.spawn(async move {
                if let Some(transaction) = begun.lock().await.take() {
                    transaction.rollback().await;
                }
                drop(places);
            });
        }
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        self.roll_back();
    }
}

/// One client transaction: links the client gives the same `txn` share it.
pub struct ClientTransaction {
    pub open: Open,
    pub log: TransactionLog,
    activity: Mutex<Activity>,
    /// How many of its links commit.
    commits: Mutex<usize>,
    /// By `(ns, link)`.
    links: Mutex<Links>,
}

impl ClientTransaction {
    pub fn new(runtime: Handle) -> Self {
        Self {
            open: Open::new(runtime),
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

    pub fn links(&self) -> MutexGuard<'_, Links> {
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
            self.open.roll_back();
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
        self.open.roll_back();
        let error = LinkError::idle(timeout);
        self.log.end(Ending::rolled_back(Outcome::Idle, Some(error.message.clone())));
        self.links().values().for_each(|link| link.end_idle(&error));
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
