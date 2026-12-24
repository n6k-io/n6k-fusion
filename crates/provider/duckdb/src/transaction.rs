//! Running SQL on DuckDB connections: alone, or in a client's transaction. DuckDB's calls block, so each runs on a
//! thread of its own.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::Duration;

use arrow::array::RecordBatch;
use duckdb::{Connection, InterruptHandle};
use futures::StreamExt;
use futures::stream::BoxStream;
use n6k_fusion_common::memory::{self, Reservation};
use n6k_fusion_common::types::Columns;
use n6k_fusion_protocol::provider::{Error, ErrorKind};
use tokio::sync::OnceCell;
use tokio::sync::mpsc::{self, Sender, error::TrySendError};

use crate::DuckDb;

type Result<T> = std::result::Result<T, Error>;

pub fn duck_error(e: duckdb::Error) -> Error {
    let said = e.to_string();
    let kind = if said.starts_with("Constraint Error") {
        ErrorKind::Constraint
    } else if said.starts_with("TransactionContext Error") || said.contains("Conflict") {
        ErrorKind::Transaction
    } else {
        ErrorKind::Other
    };
    Error::new(kind, format!("duckdb: {said}"))
}

fn lost(e: impl std::fmt::Display) -> Error {
    Error::new(ErrorKind::Internal, format!("a duckdb call ended: {e}"))
}

/// A connection, and how many statements wait for it.
struct Held {
    connection: Mutex<Connection>,
    wanted: AtomicUsize,
    /// Stops what runs on it, which ends its transaction: once the connection is gone it does nothing.
    interrupt: Arc<InterruptHandle>,
}

impl Held {
    fn new(connection: Connection) -> Arc<Self> {
        let interrupt = connection.interrupt_handle();
        Arc::new(Self { connection: Mutex::new(connection), wanted: AtomicUsize::new(0), interrupt })
    }

    /// Blocks until it is free.
    fn lock(&self) -> MutexGuard<'_, Connection> {
        self.wanted.fetch_add(1, Ordering::SeqCst);
        let guard = self.connection.lock().expect("no panic holds it");
        self.wanted.fetch_sub(1, Ordering::SeqCst);
        guard
    }
}

pub struct Transaction {
    db: Arc<DuckDb>,
    catalog: String,
    /// `None` for one read, which runs on a connection of its own.
    begun: Option<OnceCell<Arc<Held>>>,
}

impl Transaction {
    pub fn new(db: &Arc<DuckDb>, catalog: &str, single_read: bool) -> Self {
        Self { db: Arc::clone(db), catalog: catalog.to_owned(), begun: (!single_read).then(OnceCell::new) }
    }

    fn connection(&self) -> Result<Connection> {
        self.db.connection_in(&self.catalog).map_err(|why| Error::new(ErrorKind::Other, why))
    }

    async fn begun(&self) -> Result<Arc<Held>> {
        let Some(begun) = &self.begun else {
            return Err(Error::new(ErrorKind::Internal, "a write in a transaction begun for a read"));
        };
        let begin = async || {
            let held = Held::new(self.connection()?);
            blocking(&held, |c| c.execute_batch("BEGIN TRANSACTION")).await?;
            Ok::<_, Error>(held)
        };
        begun.get_or_try_init(begin).await.cloned()
    }

    /// `statement`, in the transaction.
    pub async fn run<T: Send + 'static>(
        &self,
        statement: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let held = self.begun().await?;
        tokio::task::spawn_blocking(move || statement(&held.lock())).await.map_err(lost)?
    }
}

async fn blocking(
    held: &Arc<Held>,
    statement: impl FnOnce(&Connection) -> duckdb::Result<()> + Send + 'static,
) -> Result<()> {
    let held = Arc::clone(held);
    tokio::task::spawn_blocking(move || statement(&held.lock()).map_err(duck_error)).await.map_err(lost)?
}

impl Drop for Transaction {
    /// Rolled back, or committed: a statement still running on the connection was abandoned, and would hold it.
    fn drop(&mut self) {
        if let Some(held) = self.begun.as_ref().and_then(OnceCell::get) {
            held.interrupt.interrupt();
        }
    }
}

impl Transaction {
    pub async fn commit(&self) -> Result<()> {
        match self.begun.as_ref().and_then(OnceCell::get) {
            Some(begun) => blocking(begun, |c| c.execute_batch("COMMIT")).await,
            None => Ok(()),
        }
    }
}

/// How long a stream waits for its reader before it looks again whether another statement waits for its connection.
const LOOK: Duration = Duration::from_millis(1);

/// The rows of `sql`, given `values`, as `as_served`, a batch at a time. Those last read are counted in the memory of the client this is
/// called for. In a transaction, a statement that waits for the connection has the rest read first, and counted.
pub fn stream(
    transaction: Arc<Transaction>,
    sql: String,
    values: Vec<duckdb::types::Value>,
    as_served: Columns,
) -> BoxStream<'static, Result<RecordBatch>> {
    let (last, rest) = (memory::reservation(), memory::reservation());
    let (send, receive) = mpsc::channel::<Result<RecordBatch>>(1);
    let alone = Arc::new(Alone::default());
    let reading = Arc::clone(&alone);
    tokio::spawn(async move {
        let held = match &transaction.begun {
            Some(_) => transaction.begun().await,
            None => transaction.connection().map(Held::new).inspect(|held| {
                let _ = reading.0.set(Arc::clone(&held.interrupt));
            }),
        };
        let held = match held {
            Ok(held) => held,
            Err(error) => return drop(send.send(Err(error)).await),
        };
        tokio::task::spawn_blocking(move || read(&held, &sql, &values, &as_served, &send, &rest));
    });
    futures::stream::unfold((receive, last, alone), |(mut receive, mut last, alone)| async move {
        let batch = receive.recv().await?;
        let batch = batch.and_then(|batch| {
            last.try_resize(batch.get_array_memory_size())?;
            Ok(batch)
        });
        Some((batch, (receive, last, alone)))
    })
    .boxed()
}

/// The connection of a read that has one of its own, which nothing else needs once the read is dropped.
#[derive(Default)]
struct Alone(OnceLock<Arc<InterruptHandle>>);

impl Drop for Alone {
    fn drop(&mut self) {
        if let Some(interrupt) = self.0.get() {
            interrupt.interrupt();
        }
    }
}

/// Sends each batch while the reader keeps up, or until another statement waits for the connection: then the rest are
/// read, counted in `rest`, and sent once it is let go.
fn read(
    held: &Held,
    sql: &str,
    values: &[duckdb::types::Value],
    as_served: &Columns,
    send: &Sender<Result<RecordBatch>>,
    rest: &Reservation,
) {
    let ahead = || -> Result<Vec<RecordBatch>> {
        let connection = held.lock();
        crate::sql::set(&connection, values).map_err(duck_error)?;
        let mut statement = connection.prepare(sql).map_err(duck_error)?;
        let mut ahead = Vec::new();
        for batch in statement.query_arrow([]).map_err(duck_error)? {
            let mut batch = as_served.fit(&batch)?;
            if !ahead.is_empty() {
                rest.try_grow(batch.get_array_memory_size())?;
                ahead.push(batch);
                continue;
            }
            loop {
                match send.try_send(Ok(batch)) {
                    Ok(()) => break,
                    Err(TrySendError::Closed(_)) => return Ok(Vec::new()),
                    Err(TrySendError::Full(unsent)) => {
                        batch = unsent?;
                        if held.wanted.load(Ordering::SeqCst) > 0 {
                            rest.try_grow(batch.get_array_memory_size())?;
                            ahead.push(batch);
                            break;
                        }
                        std::thread::sleep(LOOK);
                    }
                }
            }
        }
        Ok(ahead)
    };
    match ahead() {
        Ok(ahead) => {
            for batch in ahead {
                if send.blocking_send(Ok(batch)).is_err() {
                    break;
                }
            }
        }
        Err(error) => drop(send.blocking_send(Err(error))),
    }
}
