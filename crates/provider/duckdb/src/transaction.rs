//! Running SQL on DuckDB connections: alone, or in a client's transaction. DuckDB's calls block, so each runs on a
//! thread of its own.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use duckdb::Connection;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_core::error::{ErrorKind, ProviderError};
use n6k_fusion_core::types::Columns;
use n6k_fusion_core::{memory, transaction};
use tokio::sync::OnceCell;
use tokio::sync::mpsc;

use crate::DuckDb;

pub fn duck_error(e: duckdb::Error) -> DataFusionError {
    let said = e.to_string();
    let kind = if said.starts_with("Constraint Error") {
        ErrorKind::Constraint
    } else if said.starts_with("TransactionContext Error") || said.contains("Conflict") {
        ErrorKind::Transaction
    } else {
        ErrorKind::Other
    };
    ProviderError::of(kind, format!("duckdb: {said}"))
}

fn lost(e: impl std::fmt::Display) -> DataFusionError {
    DataFusionError::Internal(format!("a duckdb call ended: {e}"))
}

type Shared = Arc<Mutex<Connection>>;

pub struct Transaction {
    db: Arc<DuckDb>,
    catalog: String,
    /// `None` for one read, which runs on a connection of its own.
    begun: Option<OnceCell<Shared>>,
}

impl Transaction {
    pub fn new(db: &Arc<DuckDb>, catalog: &str, single_read: bool) -> Self {
        Self { db: Arc::clone(db), catalog: catalog.to_owned(), begun: (!single_read).then(OnceCell::new) }
    }

    async fn begun(&self) -> Result<Shared> {
        let Some(begun) = &self.begun else {
            return Err(DataFusionError::Internal("a write in a transaction begun for a read".to_owned()));
        };
        let begin = async || {
            let connection = self.db.connection_in(&self.catalog).map_err(DataFusionError::Execution)?;
            let shared = Arc::new(Mutex::new(connection));
            blocking(&shared, |c| c.execute_batch("BEGIN TRANSACTION")).await?;
            Ok::<_, DataFusionError>(shared)
        };
        begun.get_or_try_init(begin).await.cloned()
    }

    /// `statement`, in the transaction.
    pub async fn run<T: Send + 'static>(
        &self,
        statement: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let shared = self.begun().await?;
        tokio::task::spawn_blocking(move || statement(&shared.lock().expect("no panic holds it")))
            .await
            .map_err(lost)?
    }
}

async fn blocking(
    shared: &Shared,
    statement: impl FnOnce(&Connection) -> duckdb::Result<()> + Send + 'static,
) -> Result<()> {
    let shared = Arc::clone(shared);
    tokio::task::spawn_blocking(move || statement(&shared.lock().expect("no panic holds it")).map_err(duck_error))
        .await
        .map_err(lost)?
}

#[async_trait]
impl transaction::Transaction for Transaction {
    async fn commit(&self) -> Result<()> {
        match self.begun.as_ref().and_then(OnceCell::get) {
            Some(begun) => blocking(begun, |c| c.execute_batch("COMMIT")).await,
            None => Ok(()),
        }
    }
}

/// The rows of `sql`, as `schema`. Those last read are counted in the memory of the client this is called for.
pub fn stream(
    transaction: Arc<Transaction>,
    sql: String,
    schema: SchemaRef,
) -> BoxStream<'static, Result<RecordBatch>> {
    let held = memory::reservation("rows from duckdb");
    let as_served = Columns::of_table(&schema);
    match transaction.begun {
        Some(_) => stream_in(transaction, sql, as_served, held).boxed(),
        None => {
            let connection = transaction.db.connection_in(&transaction.catalog);
            stream_alone(connection, sql, as_served, held).boxed()
        }
    }
}

/// Read whole: another statement of the transaction may run before the rows are.
fn stream_in(
    transaction: Arc<Transaction>,
    sql: String,
    as_served: Columns,
    held: MemoryReservation,
) -> impl futures::Stream<Item = Result<RecordBatch>> + Send {
    futures::stream::once(async move {
        let batches = transaction
            .run(move |connection| {
                let mut statement = connection.prepare(&sql).map_err(duck_error)?;
                let mut batches = Vec::new();
                for batch in statement.query_arrow([]).map_err(duck_error)? {
                    held.try_grow(batch.get_array_memory_size())?;
                    batches.push(as_served.fit(&batch).map_err(|e| DataFusionError::Execution(e.to_string()))?);
                }
                Ok((batches, held))
            })
            .await?;
        let (batches, held) = batches;
        let kept = move |batch| {
            let _counted = &held;
            Ok(batch)
        };
        Ok::<_, DataFusionError>(futures::stream::iter(batches).map(kept))
    })
    .try_flatten()
}

/// On a connection of its own, a batch at a time.
fn stream_alone(
    connection: Result<Connection, String>,
    sql: String,
    as_served: Columns,
    held: MemoryReservation,
) -> impl futures::Stream<Item = Result<RecordBatch>> + Send {
    let (send, receive) = mpsc::channel::<Result<RecordBatch>>(1);
    tokio::task::spawn_blocking(move || {
        let read = || -> Result<()> {
            let connection = connection.map_err(DataFusionError::Execution)?;
            let mut statement = connection.prepare(&sql).map_err(duck_error)?;
            for batch in statement.query_arrow([]).map_err(duck_error)? {
                let fitted = as_served.fit(&batch).map_err(|e| DataFusionError::Execution(e.to_string()));
                if send.blocking_send(fitted).is_err() {
                    break;
                }
            }
            Ok(())
        };
        if let Err(error) = read() {
            let _ = send.blocking_send(Err(error));
        }
    });
    futures::stream::unfold((receive, held), |(mut receive, held)| async move {
        let batch = receive.recv().await?;
        held.free();
        let batch = batch.and_then(|batch| {
            held.try_grow(batch.get_array_memory_size())?;
            Ok(batch)
        });
        Some((batch, (receive, held)))
    })
}
