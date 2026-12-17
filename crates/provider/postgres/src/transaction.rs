//! Running SQL on Postgres connections: alone, or in a client's transaction.

use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion_table_providers::sql::db_connection_pool::dbconnection::AsyncDbConnection;
use datafusion_table_providers::sql::db_connection_pool::dbconnection::postgresconn::PostgresConnection;
use futures::stream::BoxStream;
use futures::{FutureExt, Stream, StreamExt, TryStreamExt};
use tokio::sync::{Mutex as AsyncMutex, OnceCell};
use tokio_postgres::types::ToSql;
use tokio_postgres::{Row, RowStream};

use crate::connector::{Connector, postgres_error};
use crate::types::{Tables, decode_rows};
use n6k_fusion_core::error::{ErrorKind, ProviderError};
use n6k_fusion_core::{memory, transaction};

const BATCH_ROWS: usize = 2048;
const CURSOR_ROWS: usize = 4 * BATCH_ROWS;
/// Before it is known how wide the rows are.
const FIRST_ROWS: usize = 512;
/// What is read at once, unless one row is larger.
const READ_BYTES: usize = 8 << 20;
/// What a row takes besides its bytes.
const ROW_BYTES: usize = 64;

/// Why a statement failed.
pub enum Failure {
    Postgres(tokio_postgres::Error),
    /// Here, so it may still run there.
    Local(DataFusionError),
}

impl From<tokio_postgres::Error> for Failure {
    fn from(e: tokio_postgres::Error) -> Self {
        Self::Postgres(e)
    }
}

/// What a query answers, counted in `held` as it arrives.
pub async fn collected(rows: RowStream, held: &MemoryReservation) -> Result<Vec<Row>, Failure> {
    let mut rows = pin!(rows);
    let mut all = Vec::new();
    while let Some(row) = rows.try_next().await? {
        held.try_grow(row.raw_size_bytes() + ROW_BYTES).map_err(Failure::Local)?;
        all.push(row);
    }
    Ok(all)
}

pub struct Transaction {
    connector: Arc<Connector>,
    /// `None` for one read, which runs on a pooled connection.
    begun: Option<OnceCell<Begun>>,
}

impl Transaction {
    pub fn new(connector: &Arc<Connector>, single_read: bool) -> Self {
        Self { connector: Arc::clone(connector), begun: (!single_read).then(OnceCell::new) }
    }

    async fn begin_once(&self) -> Result<&Begun> {
        let Some(begun) = &self.begun else {
            return Err(DataFusionError::Internal("a write in a transaction begun for a read".to_owned()));
        };
        begun.get_or_try_init(|| Begun::begin(&self.connector)).await
    }

    pub async fn run<T, E: Into<Failure>>(
        &self,
        statement: impl AsyncFnOnce(&tokio_postgres::Client) -> Result<T, E>,
    ) -> Result<T> {
        self.begin_once().await?.run(statement).await
    }
}

#[async_trait]
impl transaction::Transaction for Transaction {
    async fn commit(&self) -> Result<()> {
        match self.begun.as_ref().and_then(OnceCell::get) {
            Some(begun) => begun.commit().await,
            None => Ok(()),
        }
    }
}

struct Begun {
    connection: PostgresConnection,
    /// Held for each statement: tokio-postgres can stall when results are read side by side.
    statement: AsyncMutex<()>,
    /// A statement was sent whose end has not been seen.
    running: AtomicBool,
    cursors: AtomicU64,
}

impl Begun {
    async fn begin(connector: &Connector) -> Result<Self> {
        let begun = Self {
            connection: connector.connect_dedicated().await?,
            statement: AsyncMutex::new(()),
            running: AtomicBool::new(false),
            cursors: AtomicU64::new(0),
        };
        // A cursor is planned to return a tenth of its rows soon; these are read whole.
        let begin = "BEGIN ISOLATION LEVEL REPEATABLE READ; SET LOCAL cursor_tuple_fraction = 1";
        begun.run(async |client| client.batch_execute(begin).await).await?;
        Ok(begun)
    }

    async fn run<T, E: Into<Failure>>(
        &self,
        statement: impl AsyncFnOnce(&tokio_postgres::Client) -> Result<T, E>,
    ) -> Result<T> {
        let _alone = self.statement.lock().await;
        self.running.store(true, Ordering::SeqCst);
        match statement(&self.connection.conn).await.map_err(Into::into) {
            Err(Failure::Local(error)) => Err(error),
            done => {
                self.running.store(false, Ordering::SeqCst);
                done.map_err(|failure| match failure {
                    Failure::Postgres(error) => postgres_error(error),
                    Failure::Local(error) => error,
                })
            }
        }
    }

    /// Postgres answers the `COMMIT` of an aborted transaction with `ROLLBACK`, and no error. Any other statement in it
    /// is one.
    async fn commit(&self) -> Result<()> {
        let done = self.run(async |client| client.batch_execute("SELECT 1; COMMIT").await).await;
        done.map_err(|error| {
            let DataFusionError::External(source) = error.find_root() else { return error };
            match source.downcast_ref::<ProviderError>() {
                Some(ProviderError { kind: ErrorKind::Down, .. }) => {
                    let lost = "the connection to Postgres was lost during COMMIT: what was written there may or may not \
                                be saved";
                    ProviderError::of(ErrorKind::Transaction, lost)
                }
                _ => error,
            }
        })
    }
}

impl Drop for Begun {
    /// Postgres notices a closed connection only between statements, so one still running is cancelled.
    fn drop(&mut self) {
        if *self.running.get_mut() {
            cancel_and_retire(&self.connection);
        }
    }
}

/// The rows of `sql` in a transaction, through a cursor: other statements can run between its batches.
fn stream_in(
    transaction: Arc<Transaction>,
    sql: String,
    schema: SchemaRef,
    tables: Arc<Tables>,
    held: MemoryReservation,
) -> impl Stream<Item = Result<RecordBatch>> + Send {
    futures::stream::once(async move {
        let begun = transaction.begin_once().await?;
        let cursor = format!("n6k_{}", begun.cursors.fetch_add(1, Ordering::SeqCst));
        let declare = format!("DECLARE {cursor} NO SCROLL CURSOR FOR {sql}");
        begun.run(async |client| client.batch_execute(&declare).await).await?;
        Ok::<_, DataFusionError>(futures::stream::try_unfold(
            Some((transaction, held, FIRST_ROWS, None)),
            move |state| {
                let (schema, tables, cursor) = (Arc::clone(&schema), Arc::clone(&tables), cursor.clone());
                async move {
                    let Some((transaction, held, count, fetch)) = state else {
                        return Ok(None);
                    };
                    held.free();
                    let begun = transaction.begin_once().await?;
                    let (rows, fetch) = begun
                        .run(async |client| {
                            let fetch = match fetch {
                                Some(fetch) => fetch,
                                None => client.prepare(&format!("FETCH {count} FROM {cursor}")).await?,
                            };
                            let rows = client.query_raw(&fetch, std::iter::empty::<&(dyn ToSql + Sync)>()).await?;
                            let rows = collected(rows, &held).await?;
                            if rows.len() < count {
                                client.batch_execute(&format!("CLOSE {cursor}")).await?;
                            }
                            Ok::<_, Failure>((rows, fetch))
                        })
                        .await?;
                    let batch = decode_rows(&rows, &schema, &tables)?;
                    if rows.len() < count {
                        return Ok(Some((batch, None)));
                    }
                    let next = (READ_BYTES / (held.size() / count).max(1)).clamp(1, CURSOR_ROWS);
                    let fetch = (next == count).then_some(fetch);
                    Ok(Some((batch, Some((transaction, held, next, fetch)))))
                }
            },
        ))
    })
    .try_flatten()
}

/// A connection whose query is abandoned unless `mark_finished`.
struct Running {
    connection: PostgresConnection,
    finished: bool,
}

impl Running {
    fn mark_finished(&mut self) {
        self.finished = true;
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if !self.finished {
            cancel_and_retire(&self.connection);
        }
    }
}

/// Cancels what the connection runs and keeps the pool from using it again. The provider does both
/// when a query of its own is dropped part way, and offers no other way to ask.
fn cancel_and_retire(connection: &PostgresConnection) {
    let _ = connection.query_arrow("SELECT 1", &[], None).now_or_never();
}

/// The rows of `sql`. Those last read are counted in the memory of the client this is called for.
pub fn stream(
    transaction: Arc<Transaction>,
    sql: String,
    schema: SchemaRef,
    tables: Arc<Tables>,
) -> BoxStream<'static, Result<RecordBatch>> {
    let held = memory::reservation("rows from postgres");
    match transaction.begun {
        Some(_) => stream_in(transaction, sql, schema, tables, held).boxed(),
        None => stream_alone(Arc::clone(&transaction.connector), sql, schema, tables, held).boxed(),
    }
}

fn stream_alone(
    connector: Arc<Connector>,
    sql: String,
    schema: SchemaRef,
    tables: Arc<Tables>,
    held: MemoryReservation,
) -> impl Stream<Item = Result<RecordBatch>> + Send {
    futures::stream::once(async move {
        let running = Running { connection: connector.connect_pooled().await?, finished: false };
        let rows = running
            .connection
            .conn
            .query_raw(&sql, std::iter::empty::<&(dyn ToSql + Sync)>())
            .await
            .map_err(postgres_error)?;
        let state = (running, Box::pin(rows), held);
        Ok::<_, DataFusionError>(futures::stream::try_unfold(state, move |(mut running, mut rows, held)| {
            let (schema, tables) = (Arc::clone(&schema), Arc::clone(&tables));
            async move {
                if running.finished {
                    return Ok(None);
                }
                held.free();
                let mut batch = Vec::new();
                while batch.len() < BATCH_ROWS && held.size() < READ_BYTES {
                    let Some(row) = rows.try_next().await.map_err(postgres_error)? else {
                        running.mark_finished();
                        break;
                    };
                    held.try_grow(row.raw_size_bytes() + ROW_BYTES)?;
                    batch.push(row);
                }
                if batch.is_empty() {
                    return Ok(None);
                }
                Ok(Some((decode_rows(&batch, &schema, &tables)?, (running, rows, held))))
            }
        }))
    })
    .try_flatten()
}
