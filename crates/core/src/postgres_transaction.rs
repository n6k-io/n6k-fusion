//! Running SQL on Postgres connections: alone, or in the transaction of a client's link.

use std::collections::HashMap;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::error::{DataFusionError, Result};
use datafusion_table_providers::sql::db_connection_pool::dbconnection::AsyncDbConnection;
use datafusion_table_providers::sql::db_connection_pool::dbconnection::postgresconn::PostgresConnection;
use datafusion_table_providers::sql::db_connection_pool::postgrespool::PostgresConnectionPool;
use futures::stream::BoxStream;
use futures::{FutureExt, Stream, StreamExt, TryStreamExt};
use tokio::runtime::Handle;
use tokio::sync::{Mutex as AsyncMutex, OnceCell};
use tokio_postgres::types::ToSql;

use crate::link::MAX_FRAME_ROWS;
use crate::postgres_types::{Tables, decode_rows};

const CURSOR_ROWS: usize = 4 * MAX_FRAME_ROWS;

pub fn postgres_error(e: tokio_postgres::Error) -> DataFusionError {
    DataFusionError::External(Box::new(PostgresError(e)))
}

/// `tokio_postgres::Error` displays as "db error"; this says what Postgres said.
#[derive(Debug, thiserror::Error)]
#[error("postgres: {}", .0.as_db_error().map_or_else(|| .0.to_string(), |db| db.message().to_owned()))]
pub struct PostgresError(pub tokio_postgres::Error);

pub async fn connect(pool: &PostgresConnectionPool) -> Result<PostgresConnection> {
    pool.connect_direct().await.map_err(|e| DataFusionError::Execution(format!("cannot connect to postgres: {e}")))
}

/// One database's connections. Transactions have a pool of their own, so that idle ones leave reads
/// outside a transaction their connections.
pub struct Pools {
    pub reads: Arc<PostgresConnectionPool>,
    pub transactions: Arc<PostgresConnectionPool>,
    /// Seconds after which Postgres ends a transaction that runs nothing; 0 for never.
    pub idle_timeout: u32,
}

/// The Postgres transactions of one client transaction, by served database; each begins on first use.
#[derive(Default)]
pub struct Transactions(Mutex<HashMap<String, Arc<Transaction>>>);

impl Transactions {
    pub fn is_empty(&self) -> bool {
        self.0.lock().expect("transactions lock poisoned").is_empty()
    }

    pub fn of(&self, database: &str, pools: &Arc<Pools>) -> Arc<Transaction> {
        let mut transactions = self.0.lock().expect("transactions lock poisoned");
        let new = || Arc::new(Transaction { pools: Arc::clone(pools), begun: OnceCell::new() });
        Arc::clone(transactions.entry(database.to_owned()).or_insert_with(new))
    }

    fn take(&self) -> Vec<Arc<Transaction>> {
        self.0.lock().expect("transactions lock poisoned").drain().map(|(_, t)| t).collect()
    }

    /// Each rolls back once the last statement using it has gone.
    pub fn roll_back(&self) {
        self.take();
    }

    pub async fn commit(&self) -> Result<()> {
        for transaction in self.take() {
            if let Some(begun) = transaction.begun.get() {
                begun.commit().await?;
            }
        }
        Ok(())
    }
}

pub struct Transaction {
    pools: Arc<Pools>,
    begun: OnceCell<Begun>,
}

impl Transaction {
    async fn begun(&self) -> Result<&Begun> {
        self.begun.get_or_try_init(|| Begun::new(&self.pools)).await
    }
}

/// An open transaction; rolled back when dropped, unless committed.
struct Begun {
    /// `None` only once dropped.
    connection: Option<PostgresConnection>,
    /// Held for each statement: tokio-postgres can stall when results are read side by side.
    statement: AsyncMutex<()>,
    /// A statement was sent whose end has not been seen.
    running: AtomicBool,
    committed: AtomicBool,
    cursors: AtomicU64,
    idle_timeout: u32,
    runtime: Handle,
}

impl Begun {
    async fn new(pools: &Pools) -> Result<Self> {
        let begun = Self {
            connection: Some(connect(&pools.transactions).await?),
            statement: AsyncMutex::new(()),
            running: AtomicBool::new(false),
            committed: AtomicBool::new(false),
            cursors: AtomicU64::new(0),
            idle_timeout: pools.idle_timeout,
            runtime: Handle::current(),
        };
        // A cursor is planned to return a tenth of its rows soon; these are read whole.
        let begin = format!(
            "BEGIN ISOLATION LEVEL REPEATABLE READ; \
             SET LOCAL cursor_tuple_fraction = 1; \
             SET LOCAL idle_in_transaction_session_timeout = '{}s'",
            pools.idle_timeout
        );
        begun.run(async |client| client.batch_execute(&begin).await).await?;
        Ok(begun)
    }

    async fn run<T>(
        &self,
        statement: impl AsyncFnOnce(&tokio_postgres::Client) -> Result<T, tokio_postgres::Error>,
    ) -> Result<T> {
        let _alone = self.statement.lock().await;
        let client: &tokio_postgres::Client = &self.connection.as_ref().expect("open until dropped").conn;
        self.running.store(true, Ordering::SeqCst);
        let done = statement(client).await;
        self.running.store(false, Ordering::SeqCst);
        done.map_err(|e| {
            if client.is_closed() && self.idle_timeout > 0 {
                return DataFusionError::Execution(format!(
                    "postgres ended the transaction: {} (one idle for {} s is ended)",
                    PostgresError(e),
                    self.idle_timeout
                ));
            }
            postgres_error(e)
        })
    }

    async fn commit(&self) -> Result<()> {
        self.run(async |client| client.batch_execute("COMMIT").await).await?;
        self.committed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

impl Drop for Begun {
    fn drop(&mut self) {
        let Some(connection) = self.connection.take() else {
            return;
        };
        if *self.running.get_mut() {
            abandon(&connection);
        } else if !*self.committed.get_mut() {
            // The pool would hand the connection on with its transaction open.
            self.runtime.spawn(async move {
                if connection.conn.batch_execute("ROLLBACK").await.is_err() {
                    abandon(&connection);
                }
            });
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

/// The rows of `sql`, in `transaction` or on a connection of their own.
pub fn stream(
    pools: &Pools,
    transaction: Option<&Arc<Transaction>>,
    sql: String,
    schema: SchemaRef,
    tables: Arc<Tables>,
) -> BoxStream<'static, Result<RecordBatch>> {
    match transaction {
        Some(transaction) => stream_in(Arc::clone(transaction), sql, schema, tables).boxed(),
        None => stream_alone(Arc::clone(&pools.reads), sql, schema, tables).boxed(),
    }
}

fn stream_alone(
    pool: Arc<PostgresConnectionPool>,
    sql: String,
    schema: SchemaRef,
    tables: Arc<Tables>,
) -> impl Stream<Item = Result<RecordBatch>> + Send {
    futures::stream::once(async move {
        let running = Running { connection: connect(&pool).await?, finished: false };
        let rows = running
            .connection
            .conn
            .query_raw(&sql, std::iter::empty::<&(dyn ToSql + Sync)>())
            .await
            .map_err(postgres_error)?;
        let chunks = Box::pin(rows.chunks(MAX_FRAME_ROWS));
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
