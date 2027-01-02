//! What the server may hold for its clients, and for each.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::{Array, ArrayData};
use arrow::record_batch::RecordBatch;

use n6k_fusion_protocol::provider::{Error, ErrorKind};

use crate::context;

const MB: usize = 1 << 20;

/// What all of a server's clients share.
#[derive(Debug)]
pub struct ServerMemory {
    limit: usize,
    client_limit: usize,
    used: AtomicUsize,
    /// What this server shares with others, whose limits hold too.
    shared: Option<Arc<ServerMemory>>,
}

impl Default for ServerMemory {
    fn default() -> Self {
        Self::new(1024 * MB, 256 * MB)
    }
}

impl ServerMemory {
    /// In bytes: for all clients together, and for each.
    pub fn new(limit: usize, client_limit: usize) -> Self {
        Self { limit, client_limit, used: AtomicUsize::new(0), shared: None }
    }

    pub fn sharing(self, shared: Arc<ServerMemory>) -> Self {
        Self { client_limit: self.client_limit.min(shared.client_limit), shared: Some(shared), ..self }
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

    /// The most it could ever use.
    pub fn client_limit(&self) -> usize {
        let shared = self.server.shared.as_ref().map_or(usize::MAX, |shared| shared.limit);
        self.server.client_limit.min(shared)
    }

    fn all_used(&self) -> impl Iterator<Item = &AtomicUsize> {
        let shared = self.server.shared.as_ref().map(|shared| &shared.used);
        [&self.used, &self.server.used].into_iter().chain(shared)
    }
}

impl fmt::Display for ClientMemory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} of {} bytes", self.used(), self.client_limit())
    }
}

fn take(used: &AtomicUsize, limit: usize, bytes: usize) -> bool {
    let fits = |now: usize| now.checked_add(bytes).filter(|then| *then <= limit);
    used.fetch_update(Ordering::Relaxed, Ordering::Relaxed, fits).is_ok()
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("this needs more than the {limit} of memory {whose}: {advice}")]
pub struct Exhausted {
    limit: String,
    whose: &'static str,
    advice: &'static str,
    kind: ErrorKind,
}

impl From<Exhausted> for Error {
    fn from(error: Exhausted) -> Self {
        Self::new(error.kind, error.to_string())
    }
}

fn exhausted(limit: usize, whose: &'static str) -> Exhausted {
    let limit = if limit < MB { format!("{limit} bytes") } else { format!("{} MB", limit / MB) };
    Exhausted { limit, whose, advice: "read or write fewer rows at a time", kind: ErrorKind::Exhausted }
}

fn limited(limit: usize) -> Exhausted {
    let advice = "try again once others need less";
    Exhausted { advice, kind: ErrorKind::Limited, ..exhausted(limit, "all servers may use together") }
}

impl ClientMemory {
    pub fn unlimited() -> Self {
        Self::new(Arc::new(ServerMemory::new(usize::MAX, usize::MAX)))
    }

    /// Whatever the limit is.
    pub fn grow(&self, bytes: usize) {
        for used in self.all_used() {
            used.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    pub fn shrink(&self, bytes: usize) {
        for used in self.all_used() {
            used.fetch_sub(bytes, Ordering::Relaxed);
        }
    }

    pub fn try_grow(&self, bytes: usize) -> Result<(), Exhausted> {
        if !take(&self.used, self.server.client_limit, bytes) {
            return Err(exhausted(self.server.client_limit, "one client may use"));
        }
        if !take(&self.server.used, self.server.limit, bytes) {
            self.used.fetch_sub(bytes, Ordering::Relaxed);
            return Err(exhausted(self.server.limit, "all clients may use together"));
        }
        if let Some(shared) = &self.server.shared
            && !take(&shared.used, shared.limit, bytes)
        {
            self.used.fetch_sub(bytes, Ordering::Relaxed);
            self.server.used.fetch_sub(bytes, Ordering::Relaxed);
            return Err(limited(shared.limit));
        }
        Ok(())
    }

    pub fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }
}

/// Counted until it is dropped.
#[derive(Debug)]
pub struct Reservation {
    of: Arc<ClientMemory>,
    size: AtomicUsize,
}

impl Reservation {
    pub fn new(of: Arc<ClientMemory>) -> Self {
        Self { of, size: AtomicUsize::new(0) }
    }

    pub fn size(&self) -> usize {
        self.size.load(Ordering::Relaxed)
    }

    pub fn try_grow(&self, bytes: usize) -> Result<(), Exhausted> {
        self.of.try_grow(bytes)?;
        self.size.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    /// Whatever the limit is.
    pub fn grow(&self, bytes: usize) {
        self.of.grow(bytes);
        self.size.fetch_add(bytes, Ordering::Relaxed);
    }

    /// `bytes` of what this counts, which it no longer does.
    pub fn split(&self, bytes: usize) -> Self {
        self.size
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |size| size.checked_sub(bytes))
            .expect("it has them");
        Self { of: Arc::clone(&self.of), size: AtomicUsize::new(bytes) }
    }

    pub fn try_resize(&mut self, bytes: usize) -> Result<(), Exhausted> {
        let size = self.size();
        if bytes > size {
            return self.try_grow(bytes - size);
        }
        self.of.shrink(size - bytes);
        *self.size.get_mut() = bytes;
        Ok(())
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.of.shrink(self.size());
    }
}

/// Nothing yet, of the memory of the client whose work runs here.
pub fn reservation() -> Reservation {
    Reservation::new(context::memory())
}

/// Counts rows for as long as it lives: each allocation once, however many batches share it.
#[derive(Debug)]
pub struct RowReservation {
    held: Reservation,
    seen: HashSet<usize>,
    /// Rows that are not this client's to count. Held, so that no other allocation takes the place of one.
    shared: Vec<RecordBatch>,
    /// The allocations of `shared`.
    free: HashSet<usize>,
}

impl Default for RowReservation {
    fn default() -> Self {
        Self { held: reservation(), seen: HashSet::new(), shared: Vec::new(), free: HashSet::new() }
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

    /// Counted in `held`.
    pub fn within(held: Reservation) -> Self {
        Self { held, ..Self::default() }
    }

    pub fn of<'a>(batches: impl IntoIterator<Item = &'a RecordBatch>) -> Result<Self, Exhausted> {
        let mut kept = Self::default();
        batches.into_iter().try_for_each(|batch| kept.add(batch))?;
        Ok(kept)
    }

    pub fn add(&mut self, batch: &RecordBatch) -> Result<(), Exhausted> {
        let bytes = batch.columns().iter().map(|column| self.mark_seen_returning_new_bytes(&column.to_data())).sum();
        self.held.try_grow(bytes)
    }

    /// Those of the rows counted so far that are not `batches` have gone.
    pub fn recount<'a>(&mut self, batches: impl IntoIterator<Item = &'a RecordBatch>) -> Result<(), Exhausted> {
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

#[cfg(test)]
mod tests {
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    fn client(server: &Arc<ServerMemory>) -> Reservation {
        Reservation::new(Arc::new(ClientMemory::new(Arc::clone(server))))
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

    #[test]
    fn servers_share_a_limit() {
        let shared = Arc::new(ServerMemory::new(100, 60));
        let server = |limit, of_client| Arc::new(ServerMemory::new(limit, of_client).sharing(Arc::clone(&shared)));
        let (one, two) = (server(usize::MAX, usize::MAX), server(50, 20));
        let (ann, bob, cat) = (client(&one), client(&one), client(&two));
        let refused = |by: &Reservation, bytes| Error::from(by.try_grow(bytes).unwrap_err());
        assert_eq!((ann.of.client_limit(), cat.of.client_limit()), (60, 20));
        ann.try_grow(60).unwrap();
        assert_eq!(refused(&ann, 1).kind, ErrorKind::Exhausted);
        assert_eq!(refused(&cat, 21).kind, ErrorKind::Exhausted);
        cat.try_grow(20).unwrap();
        let error = refused(&bob, 21);
        assert_eq!(error.kind, ErrorKind::Limited);
        assert!(error.message.contains("all servers"), "{error}");
        assert_eq!((bob.of.used(), one.used(), two.used(), shared.used()), (0, 60, 20, 80));
        bob.grow(30);
        assert_eq!(shared.used(), 110);
        drop((ann, bob, cat));
        assert_eq!((one.used(), two.used(), shared.used()), (0, 0, 0));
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
