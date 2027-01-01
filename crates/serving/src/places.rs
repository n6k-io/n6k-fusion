//! How many queries run at once. Each takes a place of every limit it is under, all together or none, so that one that waits
//! has none that others could use. All wait in one line, whatever limits they are under.

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use n6k_fusion_protocol::provider::{Error, ErrorKind};
use tokio::sync::oneshot;
use tokio::time::{Instant, timeout_at};

pub const QUEUE_TIME: Duration = Duration::from_secs(10);

/// So many places.
#[derive(Debug)]
pub struct Limit {
    most: usize,
    whose: &'static str,
    /// Changed only with the `LINE` locked.
    used: AtomicUsize,
}

impl Limit {
    fn new(most: NonZeroUsize, whose: &'static str) -> Arc<Self> {
        Arc::new(Self { most: most.get(), whose, used: AtomicUsize::new(0) })
    }

    /// Of the servers given it, together.
    pub fn of_servers(most: NonZeroUsize) -> Arc<Self> {
        Self::new(most, "all servers together")
    }

    fn is_full(&self) -> bool {
        self.used.load(Ordering::Relaxed) >= self.most
    }
}

struct Waiting {
    id: u64,
    limits: Arc<[Arc<Limit>]>,
    call: oneshot::Sender<Places>,
}

static LINE: Mutex<VecDeque<Waiting>> = Mutex::new(VecDeque::new());

fn line() -> MutexGuard<'static, VecDeque<Waiting>> {
    LINE.lock().expect("line lock poisoned")
}

/// With the `LINE` locked.
fn taken(limits: &Arc<[Arc<Limit>]>) -> Option<Places> {
    if limits.iter().any(|limit| limit.is_full()) {
        return None;
    }
    for limit in limits.iter() {
        limit.used.fetch_add(1, Ordering::Relaxed);
    }
    Some(Places(Arc::clone(limits)))
}

/// Given back once they are dropped.
#[derive(Debug, Default)]
pub struct Places(Arc<[Arc<Limit>]>);

impl Places {
    /// With the `LINE` locked.
    fn give_back(&mut self) {
        for limit in std::mem::take(&mut self.0).iter() {
            limit.used.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl Drop for Places {
    fn drop(&mut self) {
        if self.0.is_empty() {
            return;
        }
        let mut line = line();
        self.give_back();
        for waiting in std::mem::take(&mut *line) {
            match taken(&waiting.limits) {
                None => line.push_back(waiting),
                Some(places) => {
                    if let Err(mut unwanted) = waiting.call.send(places) {
                        unwanted.give_back();
                    }
                }
            }
        }
    }
}

/// Leaves the line once it is dropped.
struct InLine(u64);

impl Drop for InLine {
    fn drop(&mut self) {
        line().retain(|waiting| waiting.id != self.0);
    }
}

/// The limits that a client's queries are under.
#[derive(Clone, Debug, Default)]
pub struct Wants {
    limits: Arc<[Arc<Limit>]>,
    queue_time: Duration,
}

impl Wants {
    fn refused(&self) -> Error {
        let full = self.limits.iter().find(|limit| limit.is_full()).or(self.limits.first());
        let full = full.map_or_else(String::new, |limit| format!("{} may run {} at once", limit.whose, limit.most));
        let why = format!("too many queries run: {full}, and none ended within {:?}", self.queue_time);
        Error::new(ErrorKind::Limited, why)
    }

    async fn places_by(&self, until: Instant) -> Result<Places, Error> {
        let (called, _in_line) = {
            let mut line = line();
            if let Some(places) = taken(&self.limits) {
                return Ok(places);
            }
            static IDS: AtomicU64 = AtomicU64::new(0);
            let (id, (call, called)) = (IDS.fetch_add(1, Ordering::Relaxed), oneshot::channel());
            line.push_back(Waiting { id, limits: Arc::clone(&self.limits), call });
            (called, InLine(id))
        };
        match timeout_at(until, called).await {
            Ok(Ok(places)) => Ok(places),
            _ => Err(self.refused()),
        }
    }

    /// Waits for them for as long as it may.
    pub async fn places(&self) -> Result<Places, Error> {
        self.places_by(Instant::now() + self.queue_time).await
    }
}

/// Those of one transaction, whose statements share them.
#[derive(Debug, Default)]
pub struct Shared {
    /// Of the statements that run, and of `kept`. Held while one waits for them.
    taken: tokio::sync::Mutex<Weak<Places>>,
    /// Until the transaction ends.
    kept: Mutex<Option<Arc<Places>>>,
}

impl Shared {
    fn kept(&self) -> MutexGuard<'_, Option<Arc<Places>>> {
        self.kept.lock().expect("kept lock poisoned")
    }

    /// The transaction has ended once what this gives is dropped.
    pub fn end(&self) -> Option<Arc<Places>> {
        self.kept().take()
    }

    /// For one statement, and with `keeps`, until the transaction's `end`.
    pub async fn places(&self, wants: &Wants, keeps: bool) -> Result<Arc<Places>, Error> {
        if wants.limits.is_empty() {
            return Ok(Arc::default());
        }
        let until = Instant::now() + wants.queue_time;
        let mut taken = timeout_at(until, self.taken.lock()).await.map_err(|_| wants.refused())?;
        let places = match taken.upgrade() {
            Some(places) => places,
            None => Arc::new(wants.places_by(until).await?),
        };
        *taken = Arc::downgrade(&places);
        if keeps {
            *self.kept() = Some(Arc::clone(&places));
        }
        Ok(places)
    }
}

/// What a server limits its clients to.
#[derive(Debug)]
pub struct Parallel {
    pub of_servers: Option<Arc<Limit>>,
    pub of_client: Option<NonZeroUsize>,
    pub queue_time: Duration,
}

impl Default for Parallel {
    fn default() -> Self {
        Self { of_servers: None, of_client: None, queue_time: QUEUE_TIME }
    }
}

impl Parallel {
    /// For a new client.
    pub fn wants(&self) -> Wants {
        let own = self.of_client.map(|most| Limit::new(most, "one connection"));
        let limits = own.into_iter().chain(self.of_servers.clone()).collect();
        Wants { limits, queue_time: self.queue_time }
    }
}
