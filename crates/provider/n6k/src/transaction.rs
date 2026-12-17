//! A client transaction's part on the remote, and the reads it runs.

use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use futures::stream::BoxStream;
use futures::{FutureExt, Stream, StreamExt, TryStreamExt};
use n6k_fusion_core::memory::{self, RowReservation};
use n6k_fusion_core::transaction;
use n6k_fusion_crossing::error::log_panic;
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard, mpsc};
use tokio::task::AbortHandle;

use crate::client::Remote;
use crate::link::Link;
use crate::plan::Statement;
use crate::write::Slice;

pub struct Transaction {
    remote: Arc<Remote>,
    catalog: String,
    /// It is one read, which is all of its transaction on the remote.
    single: bool,
    link: Arc<AsyncMutex<Option<Link>>>,
    queue: Arc<Queue>,
    wrote: AtomicBool,
    /// The parts so far of a statement that comes in several writes: a remote without transactions takes only one.
    pub parts: Mutex<Vec<Slice>>,
    reads: Mutex<Vec<AbortHandle>>,
}

/// Those that wait for the link, which a read that has it makes way for.
#[derive(Default)]
struct Queue {
    waiting: AtomicUsize,
    joined: Notify,
}

struct Place<'a>(&'a Queue);

impl Drop for Place<'_> {
    fn drop(&mut self) {
        self.0.waiting.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Queue {
    fn join(&self) -> Place<'_> {
        self.waiting.fetch_add(1, Ordering::SeqCst);
        self.joined.notify_waiters();
        Place(self)
    }

    async fn wait_for_waiter(&self) {
        loop {
            let mut joined = std::pin::pin!(self.joined.notified());
            joined.as_mut().enable();
            if self.waiting.load(Ordering::SeqCst) > 0 {
                return;
            }
            joined.await;
        }
    }
}

/// The link, for one statement.
pub struct Held(OwnedMutexGuard<Option<Link>>);

impl std::ops::Deref for Held {
    type Target = Link;

    fn deref(&self) -> &Link {
        self.0.as_ref().expect("opened when it was taken")
    }
}

impl std::ops::DerefMut for Held {
    fn deref_mut(&mut self) -> &mut Link {
        self.0.as_mut().expect("opened when it was taken")
    }
}

impl Transaction {
    pub fn new(remote: &Arc<Remote>, catalog: &str, single: bool) -> Self {
        Self {
            remote: Arc::clone(remote),
            catalog: catalog.to_owned(),
            single,
            link: Arc::default(),
            queue: Arc::default(),
            wrote: AtomicBool::new(false),
            parts: Mutex::default(),
            reads: Mutex::default(),
        }
    }

    async fn open_link(&self) -> Result<Link> {
        let (lent, opened) = self.remote.lend_to_client(&self.catalog).await?;
        Ok(Link::open(lent, opened.ns)?)
    }

    /// The link, once no other statement runs on it.
    pub async fn lock_link(&self) -> Result<Held> {
        let _place = self.queue.join();
        let mut link = Arc::clone(&self.link).lock_owned().await;
        if link.is_none() {
            *link = Some(self.open_link().await?);
        }
        Ok(Held(link))
    }

    pub async fn lock_link_for_write(&self) -> Result<Held> {
        if self.single {
            return Err(DataFusionError::Internal("a write in a transaction begun for a read".to_owned()));
        }
        self.wrote.store(true, Ordering::SeqCst);
        self.lock_link().await
    }

    /// The rows of a statement of one slice. Those not yet taken are counted in the memory of the client this is called for.
    pub async fn read(self: Arc<Self>, statement: Statement) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let held = memory::reservation("rows from a remote");
        if self.single {
            let mut link = self.open_link().await?;
            link.start(&statement, true)?;
            return Ok(alone(link, held).boxed());
        }
        let mut link = self.lock_link().await?;
        link.start(&statement, false)?;
        let (sender, receiver) = mpsc::channel(1);
        let pump = pumped(link, Arc::clone(&self.queue), sender.clone(), RowReservation::default());
        let pump = tokio::spawn(async move {
            let pumped = AssertUnwindSafe(pump).catch_unwind().await;
            let pumped = pumped.unwrap_or_else(|panic| {
                log_panic("a read of a remote", &*panic);
                Err(DataFusionError::Internal("n6k-fusion failed on the rows of a remote".to_owned()))
            });
            if let Err(error) = pumped {
                let _ = sender.send(Err(error)).await;
            }
        });
        self.reads.lock().expect("reads lock poisoned").push(pump.abort_handle());
        let rows =
            futures::stream::try_unfold((receiver, held, self), |(mut receiver, held, transaction)| async move {
                let Some(batch) = receiver.recv().await else { return Ok(None) };
                let batch: RecordBatch = batch?;
                held.try_resize(batch.get_array_memory_size())?;
                Ok(Some((batch, (receiver, held, transaction))))
            });
        Ok(rows.boxed())
    }
}

fn alone(link: Link, held: MemoryReservation) -> impl Stream<Item = Result<RecordBatch>> + Send {
    futures::stream::try_unfold((link, held), |(mut link, held)| async move {
        let Some(batches) = link.next(0).await? else {
            link.discard_rest().await?;
            return Ok::<_, DataFusionError>(None);
        };
        held.try_resize(batches.iter().map(RecordBatch::get_array_memory_size).sum())?;
        Ok(Some((futures::stream::iter(batches.into_iter().map(Ok)), (link, held))))
    })
    .try_flatten()
}

/// Hands a read's rows on as they are taken. Once another statement waits for the link, the rest are taken in at once,
/// and counted: it could be what takes these that waits.
async fn pumped(
    mut link: Held,
    queue: Arc<Queue>,
    sender: mpsc::Sender<Result<RecordBatch>>,
    mut kept: RowReservation,
) -> Result<()> {
    let mut left = Vec::new();
    while let Some(batches) = link.next(0).await? {
        for batch in batches {
            if left.is_empty() {
                tokio::select! {
                    biased;
                    sent = sender.reserve() => {
                        // With no one to take them, the rest are let go of: to stop would roll the transaction back.
                        if let Ok(place) = sent {
                            place.send(Ok(batch));
                        }
                        continue;
                    }
                    () = queue.wait_for_waiter() => {}
                }
            }
            if !sender.is_closed() {
                kept.add(&batch)?;
                left.push(batch);
            }
        }
    }
    link.discard_rest().await?;
    drop(link);
    for batch in left {
        if sender.send(Ok(batch)).await.is_err() {
            break;
        }
    }
    Ok(())
}

#[async_trait]
impl transaction::Transaction for Transaction {
    async fn commit(&self) -> Result<()> {
        // What only read is rolled back: that cannot fail, and another database may have committed already.
        if !self.wrote.load(Ordering::SeqCst) {
            return Ok(());
        }
        self.lock_link().await?.commit().await
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        for read in self.reads.lock().expect("reads lock poisoned").drain(..) {
            read.abort();
        }
    }
}
