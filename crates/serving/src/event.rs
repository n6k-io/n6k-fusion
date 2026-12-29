//! What a host is told of: each connection, transaction, statement and request, once it has ended.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use n6k_fusion_common::context::Context;
use tokio::sync::mpsc::{Receiver, Sender, channel};

/// More that wait for the host are dropped.
const WAITING: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Connection,
    Transaction,
    Statement,
    Request,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Ok,
    Error,
    /// The client stopped it, or left.
    Cancelled,
    /// It waited too long for the client.
    Idle,
}

#[derive(Clone, Debug)]
pub struct Event {
    pub kind: Kind,
    pub context: Context,
    /// The database whose link or request it was.
    pub catalog: Option<String>,
    pub verb: Option<&'static str>,
    /// As `catalog.schema.table`, the one written first; of an RPC, its name.
    pub tables: Vec<String>,
    /// Written, or else sent to the client.
    pub rows: Option<u64>,
    pub started: SystemTime,
    pub duration: Duration,
    pub outcome: Outcome,
    /// As the client was told.
    pub error: Option<String>,
    /// How many events before this one the host was not told of.
    pub dropped: u64,
}

/// Where events go; nowhere by default.
#[derive(Clone, Default)]
pub struct Events(Option<Arc<Sink>>);

struct Sink {
    sender: Sender<Event>,
    dropped: AtomicU64,
}

impl Events {
    pub fn new() -> (Self, Receiver<Event>) {
        let (sender, receiver) = channel(WAITING);
        (Self(Some(Arc::new(Sink { sender, dropped: AtomicU64::new(0) }))), receiver)
    }

    pub fn wanted(&self) -> bool {
        self.0.is_some()
    }

    fn tell(&self, mut event: Event) {
        let Some(sink) = &self.0 else {
            return;
        };
        match sink.sender.try_reserve() {
            Ok(place) => {
                event.dropped = sink.dropped.swap(0, Ordering::SeqCst);
                place.send(event);
            }
            Err(_) => drop(sink.dropped.fetch_add(1, Ordering::SeqCst)),
        }
    }

    /// A client that got no connection.
    pub fn refused(&self, error: String) {
        self.start(Kind::Connection, &Context::default()).end(Outcome::Error, Some(error));
    }

    pub fn start(&self, kind: Kind, context: &Context) -> PendingEvent {
        PendingEvent {
            events: self.clone(),
            since: Instant::now(),
            event: Some(Event {
                kind,
                context: Arc::clone(context),
                catalog: None,
                verb: None,
                tables: Vec::new(),
                rows: None,
                started: SystemTime::now(),
                duration: Duration::ZERO,
                outcome: Outcome::Cancelled,
                error: None,
                dropped: 0,
            }),
        }
    }
}

/// Something under way. Dropped before `end`, it was cancelled.
pub struct PendingEvent {
    events: Events,
    since: Instant,
    event: Option<Event>,
}

impl PendingEvent {
    /// Nothing, once it has ended.
    pub fn note(&mut self, fact: impl FnOnce(&mut Event)) {
        if let Some(event) = &mut self.event {
            fact(event);
        }
    }

    /// The host is not told.
    pub fn forget(&mut self) {
        self.event = None;
    }

    pub fn end(&mut self, outcome: Outcome, error: Option<String>) {
        if let Some(mut event) = self.event.take() {
            (event.outcome, event.error, event.duration) = (outcome, error, self.since.elapsed());
            self.events.tell(event);
        }
    }
}

impl Drop for PendingEvent {
    fn drop(&mut self) {
        self.end(Outcome::Cancelled, None);
    }
}

/// How a client's transaction ended.
#[derive(Clone, Debug)]
pub struct Ending {
    pub verb: &'static str,
    pub outcome: Outcome,
    pub error: Option<String>,
}

impl Ending {
    pub fn committed() -> Self {
        Self { verb: "commit", outcome: Outcome::Ok, error: None }
    }

    pub fn rolled_back(outcome: Outcome, error: Option<String>) -> Self {
        Self { verb: "rollback", outcome, error }
    }
}

/// A transaction's, from its first statement.
#[derive(Default)]
pub struct TransactionLog {
    entry: Mutex<Option<PendingEvent>>,
    ending: OnceLock<Ending>,
}

impl TransactionLog {
    pub fn start(&self, events: &Events, context: &Context) {
        let mut entry = self.entry.lock().expect("entry lock poisoned");
        if entry.is_none() && self.ending.get().is_none() {
            let mut started = events.start(Kind::Transaction, context);
            started.note(|event| event.verb = Some("rollback"));
            *entry = Some(started);
        }
    }

    /// The first ending is the one that counts.
    pub fn end(&self, ending: Ending) {
        if self.ending.set(ending.clone()).is_ok()
            && let Some(mut entry) = self.entry.lock().expect("entry lock poisoned").take()
        {
            entry.note(|event| event.verb = Some(ending.verb));
            entry.end(ending.outcome, ending.error);
        }
    }

    pub fn ending(&self) -> Option<&Ending> {
        self.ending.get()
    }
}

/// What a statement did, as it goes.
#[derive(Default)]
pub struct Facts {
    pub verb: OnceLock<&'static str>,
    pub tables: OnceLock<Vec<String>>,
    pub sent: AtomicU64,
    pub written: AtomicU64,
}

impl Facts {
    /// How many rows it wrote, or else sent.
    pub fn rows(&self) -> Option<u64> {
        let writes = *self.verb.get()? != "select";
        Some(if writes { &self.written } else { &self.sent }.load(Ordering::SeqCst))
    }
}
