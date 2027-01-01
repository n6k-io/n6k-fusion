//! How many queries run at once. Each takes a place of every limit it is under, all together or none, so that one that waits
//! has none that others could use. All wait in one line, whatever limits they are under.

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use n6k_fusion_protocol::limits::{DatabaseLimits, Limit};
use n6k_fusion_protocol::provider::{Error, ErrorKind};
use tokio::sync::oneshot;
use tokio::time::{Instant, timeout_at};

pub const QUEUE_TIME: Duration = Duration::from_secs(10);

/// One that a query is under, and whose it is, for errors.
#[derive(Clone, Debug)]
struct Under(Arc<Limit>, &'static str);

struct Waiting {
    id: u64,
    limits: Arc<[Under]>,
    call: oneshot::Sender<Places>,
}

static LINE: Mutex<VecDeque<Waiting>> = Mutex::new(VecDeque::new());

fn line() -> MutexGuard<'static, VecDeque<Waiting>> {
    LINE.lock().expect("line lock poisoned")
}

/// With the `LINE` locked.
fn taken(limits: &Arc<[Under]>) -> Option<Places> {
    if limits.iter().any(|Under(limit, _)| limit.is_full()) {
        return None;
    }
    limits.iter().for_each(|Under(limit, _)| limit.take());
    Some(Places(Arc::clone(limits)))
}

/// Given back once they are dropped.
#[derive(Debug, Default)]
pub struct Places(Arc<[Under]>);

impl Places {
    /// With the `LINE` locked.
    fn give_back(&mut self) {
        std::mem::take(&mut self.0).iter().for_each(|Under(limit, _)| limit.give_back());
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
    limits: Arc<[Under]>,
    queue_time: Duration,
}

impl Wants {
    fn refused(&self) -> Error {
        let full = |Under(limit, whose): &Under| format!("{whose} may run {} at once", limit.most());
        let full = self
            .limits
            .iter()
            .find(|Under(limit, _)| limit.is_full())
            .or(self.limits.first())
            .map(full)
            .unwrap_or_default();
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

    /// Of a query on databases that have `limits` too.
    pub fn on(&self, limits: &[Arc<DatabaseLimits>]) -> Self {
        let mut wants = self.clone();
        for of in limits {
            let Some(places) = &of.places else { continue };
            let is_first = wants.limits.is_empty();
            wants.queue_time = if is_first { of.queue_time } else { wants.queue_time.min(of.queue_time) };
            if !wants.limits.iter().any(|Under(limit, _)| Arc::ptr_eq(limit, places)) {
                let more = Under(Arc::clone(places), "its database");
                wants.limits = wants.limits.iter().cloned().chain([more]).collect();
            }
        }
        wants
    }

    /// Those of it that none of `held` is of.
    fn beyond(&self, held: &[Arc<Places>]) -> Self {
        let is_held = |Under(limit, _): &Under| held.iter().any(|places| places.is_of(limit));
        Self { limits: self.limits.iter().filter(|under| !is_held(under)).cloned().collect(), ..self.clone() }
    }
}

impl Places {
    fn is_of(&self, limit: &Arc<Limit>) -> bool {
        self.0.iter().any(|Under(held, _)| Arc::ptr_eq(held, limit))
    }
}

/// How long a statement on databases that have `limits` may be worked on, at the most.
pub fn query_time(limits: &[Arc<DatabaseLimits>]) -> Option<Duration> {
    limits.iter().filter_map(|of| of.query_time).min()
}

/// Of a transaction, some for each statement that was the first to need them.
type Held = Vec<Arc<Places>>;

/// Those of one transaction, whose statements share them.
#[derive(Debug, Default)]
pub struct Shared {
    /// Of the statements that run, and of `kept`. Held while one waits for more.
    taken: tokio::sync::Mutex<Vec<Weak<Places>>>,
    /// Until the transaction ends.
    kept: Mutex<Held>,
}

impl Shared {
    fn kept(&self) -> MutexGuard<'_, Held> {
        self.kept.lock().expect("kept lock poisoned")
    }

    /// The transaction has ended once what this gives is dropped.
    pub fn end(&self) -> Held {
        std::mem::take(&mut *self.kept())
    }

    /// For one statement, and with `keeps`, until the transaction's `end`. It waits only for what the transaction does not
    /// have.
    pub async fn places(&self, wants: &Wants, keeps: bool) -> Result<Held, Error> {
        if wants.limits.is_empty() {
            return Ok(Held::new());
        }
        let until = Instant::now() + wants.queue_time;
        let mut taken = timeout_at(until, self.taken.lock()).await.map_err(|_| wants.refused())?;
        let mut held: Held = taken.iter().filter_map(Weak::upgrade).collect();
        let more = wants.beyond(&held);
        if !more.limits.is_empty() {
            held.push(Arc::new(more.places_by(until).await?));
        }
        *taken = held.iter().map(Arc::downgrade).collect();
        held.retain(|places| wants.limits.iter().any(|Under(limit, _)| places.is_of(limit)));
        if keeps {
            let mut kept = self.kept();
            let more = held.iter().filter(|places| !kept.iter().any(|one| Arc::ptr_eq(one, places)));
            let more: Held = more.cloned().collect();
            kept.extend(more);
        }
        Ok(held)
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
        let own = self.of_client.map(|most| Under(Limit::new(most), "one connection"));
        let shared = self.of_servers.clone().map(|limit| Under(limit, "all servers together"));
        let limits = own.into_iter().chain(shared).collect();
        Wants { limits, queue_time: self.queue_time }
    }
}
