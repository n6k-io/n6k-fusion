//! Running SQL on Postgres connections: alone, or in a client's transaction.

use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::error::{DataFusionError, Result};
use datafusion_table_providers::sql::db_connection_pool::dbconnection::AsyncDbConnection;
use datafusion_table_providers::sql::db_connection_pool::dbconnection::postgresconn::PostgresConnection;
use futures::stream::BoxStream;
use futures::{FutureExt, Stream, StreamExt, TryStreamExt};
use tokio::sync::{Mutex as AsyncMutex, OnceCell};
use tokio_postgres::types::ToSql;

use crate::connector::{Connector, postgres_error};
use crate::types::{Tables, decode_rows};
use n6k_fusion_core::transaction;

const BATCH_ROWS: usize = 2048;
const CURSOR_ROWS: usize = 4 * BATCH_ROWS;

pub struct Transaction {
    connector: Arc<Connector>,
    /// `None` for one read, which runs on a pooled connection.
    begun: Option<OnceCell<Begun>>,
}

impl Transaction {
    pub fn new(connector: &Arc<Connector>, single_read: bool) -> Self {
        Self { connector: Arc::clone(connector), begun: (!single_read).then(OnceCell::new) }
    }

    async fn begun(&self) -> Result<&Begun> {
        let Some(begun) = &self.begun else {
            return Err(DataFusionError::Internal("a write in a transaction begun for a read".to_owned()));
        };
        begun.get_or_try_init(|| Begun::new(&self.connector)).await
    }

    pub async fn run<T>(
        &self,
        statement: impl AsyncFnOnce(&tokio_postgres::Client) -> Result<T, tokio_postgres::Error>,
    ) -> Result<T> {
        self.begun().await?.run(statement).await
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
    async fn new(connector: &Connector) -> Result<Self> {
        let begun = Self {
            connection: connector.own().await?,
            statement: AsyncMutex::new(()),
            running: AtomicBool::new(false),
            cursors: AtomicU64::new(0),
        };
        // A cursor is planned to return a tenth of its rows soon; these are read whole.
        let begin = "BEGIN ISOLATION LEVEL REPEATABLE READ; SET LOCAL cursor_tuple_fraction = 1";
        begun.run(async |client| client.batch_execute(begin).await).await?;
        Ok(begun)
    }

    async fn run<T>(
        &self,
        statement: impl AsyncFnOnce(&tokio_postgres::Client) -> Result<T, tokio_postgres::Error>,
    ) -> Result<T> {
        let _alone = self.statement.lock().await;
        self.running.store(true, Ordering::SeqCst);
        let done = statement(&self.connection.conn).await;
        self.running.store(false, Ordering::SeqCst);
        done.map_err(postgres_error)
    }

    async fn commit(&self) -> Result<()> {
        self.run(async |client| client.batch_execute("COMMIT").await).await
    }
}

impl Drop for Begun {
    /// Postgres notices a closed connection only between statements, so one still running is cancelled.
    fn drop(&mut self) {
        if *self.running.get_mut() {
            abandon(&self.connection);
        }
    }
}

/// The rows of `sql` in a transaction, through a cursor: other statements can run between its batches.
fn stream_in(
    transaction: Arc<Transaction>,
    sql: String,
    schema: SchemaRef,
    tables: Arc<Tables>,
) -> impl Stream<Item = Result<RecordBatch>> + Send {
    futures::stream::once(async move {
        let begun = transaction.begun().await?;
        let cursor = format!("n6k_{}", begun.cursors.fetch_add(1, Ordering::SeqCst));
        let declare = format!("DECLARE {cursor} NO SCROLL CURSOR FOR {sql}");
        let fetch = format!("FETCH {CURSOR_ROWS} FROM {cursor}");
        let fetch = begun
            .run(async |client| {
                client.batch_execute(&declare).await?;
                client.prepare(&fetch).await
            })
            .await?;
        Ok::<_, DataFusionError>(futures::stream::try_unfold(Some((transaction, fetch)), move |state| {
            let (schema, tables, cursor) = (Arc::clone(&schema), Arc::clone(&tables), cursor.clone());
            async move {
                let Some((transaction, fetch)) = state else {
                    return Ok(None);
                };
                let begun = transaction.begun().await?;
                let rows = begun
                    .run(async |client| {
                        let rows = client.query(&fetch, &[]).await?;
                        if rows.len() < CURSOR_ROWS {
                            client.batch_execute(&format!("CLOSE {cursor}")).await?;
                        }
                        Ok(rows)
                    })
                    .await?;
                let more = rows.len() == CURSOR_ROWS;
                Ok(Some((decode_rows(&rows, &schema, &tables)?, more.then_some((transaction, fetch)))))
            }
        }))
    })
    .try_flatten()
}

/// A connection whose query is abandoned unless `finish`ed.
struct Running {
    connection: PostgresConnection,
    finished: bool,
}

impl Running {
    fn finish(&mut self) {
        self.finished = true;
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if !self.finished {
            abandon(&self.connection);
        }
    }
}

/// Cancels what the connection runs and keeps the pool from using it again. The provider does both
/// when a query of its own is dropped part way, and offers no other way to ask.
fn abandon(connection: &PostgresConnection) {
    let _ = connection.query_arrow("SELECT 1", &[], None).now_or_never();
}

/// The rows of `sql`.
pub fn stream(
    transaction: Arc<Transaction>,
    sql: String,
    schema: SchemaRef,
    tables: Arc<Tables>,
) -> BoxStream<'static, Result<RecordBatch>> {
    match transaction.begun {
        Some(_) => stream_in(transaction, sql, schema, tables).boxed(),
        None => stream_alone(Arc::clone(&transaction.connector), sql, schema, tables).boxed(),
    }
}

fn stream_alone(
    connector: Arc<Connector>,
    sql: String,
    schema: SchemaRef,
    tables: Arc<Tables>,
) -> impl Stream<Item = Result<RecordBatch>> + Send {
    futures::stream::once(async move {
        let running = Running { connection: connector.pooled().await?, finished: false };
        let rows = running
            .connection
            .conn
            .query_raw(&sql, std::iter::empty::<&(dyn ToSql + Sync)>())
            .await
            .map_err(postgres_error)?;
        let chunks = Box::pin(rows.chunks(BATCH_ROWS));
        Ok::<_, DataFusionError>(futures::stream::try_unfold((running, chunks), move |(mut running, mut chunks)| {
            let (schema, tables) = (Arc::clone(&schema), Arc::clone(&tables));
            async move {
                let Some(rows) = pin!(chunks.next()).await else {
                    running.finish();
                    return Ok(None);
                };
                let rows = rows.into_iter().collect::<Result<Vec<_>, _>>().map_err(postgres_error)?;
                Ok(Some((decode_rows(&rows, &schema, &tables)?, (running, chunks))))
            }
        }))
    })
    .try_flatten()
}
