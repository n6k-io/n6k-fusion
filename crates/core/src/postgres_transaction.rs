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
use datafusion_table_providers::util::secrets::to_secret_map;
use futures::stream::BoxStream;
use futures::{FutureExt, Stream, StreamExt, TryStreamExt};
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

/// Reads outside a transaction share a pool. A transaction has a connection to itself, closed when it
/// ends: Postgres rolls back whatever was not committed.
pub struct Connector {
    params: HashMap<String, String>,
    pool: PostgresConnectionPool,
}

impl Connector {
    /// `params` are the pool's: `host`, `port`, `user`, `pass`, `db`, `sslmode`.
    pub async fn new(params: HashMap<String, String>) -> Result<Self> {
        let pool = PostgresConnectionPool::new(to_secret_map(params.clone())).await.map_err(cannot_connect)?;
        Ok(Self { params, pool })
    }

    pub async fn pooled(&self) -> Result<PostgresConnection> {
        self.pool.connect_direct().await.map_err(cannot_connect)
    }

    /// The provider connects only through a pool: one of one, which goes when its connection does.
    async fn own(&self) -> Result<PostgresConnection> {
        let mut params = self.params.clone();
        params.insert("connection_pool_size".to_owned(), "1".to_owned());
        let pool = PostgresConnectionPool::new(to_secret_map(params)).await.map_err(cannot_connect)?;
        pool.connect_direct().await.map_err(cannot_connect)
    }
}

fn cannot_connect(e: impl std::fmt::Display) -> DataFusionError {
    DataFusionError::Execution(format!("cannot connect to postgres: {e}"))
}

/// The Postgres transactions of one client transaction, by served database; each begins on first use.
/// Links the client gives the same `txn` share one of these.
#[derive(Default)]
pub struct Transactions {
    open: Mutex<HashMap<String, Arc<Transaction>>>,
    rolled_back: AtomicBool,
    written: Mutex<Option<Written>>,
}

/// The one database a transaction has written: more would need two-phase commit.
struct Written {
    database: String,
    transactional: bool,
}

/// A statement the transaction cannot take without risking what its `COMMIT` promises.
#[derive(Debug, thiserror::Error)]
pub enum NotAllowed {
    #[error("{0:?} does not support transactions: COMMIT before using it again")]
    Again(String),
    #[error("cannot write to {0:?} and {1:?} in one transaction: {2:?} does not support transactions")]
    Alone(String, String, String),
    #[error("cannot write to {0:?} and {1:?} in one transaction: that needs two-phase commit, which n6k-fusion does not do yet")]
    TwoPhase(String, String),
}

impl Transactions {
    pub fn is_empty(&self) -> bool {
        self.open.lock().expect("transactions lock poisoned").is_empty()
    }

    pub fn of(&self, database: &str, connector: &Arc<Connector>) -> Arc<Transaction> {
        let mut transactions = self.open.lock().expect("transactions lock poisoned");
        let new = || Arc::new(Transaction { connector: Arc::clone(connector), begun: OnceCell::new() });
        Arc::clone(transactions.entry(database.to_owned()).or_insert_with(new))
    }

    fn take(&self) -> Vec<Arc<Transaction>> {
        self.open.lock().expect("transactions lock poisoned").drain().map(|(_, t)| t).collect()
    }

    /// Each connection closes, so rolls back, once the last statement using it has gone.
    pub fn roll_back(&self) {
        self.rolled_back.store(true, Ordering::SeqCst);
        self.take();
    }

    /// An error if a link has rolled back: what others did is gone, so none may go on or commit.
    pub fn check(&self) -> Result<()> {
        if self.rolled_back.load(Ordering::SeqCst) {
            return Err(DataFusionError::Execution("the transaction was rolled back".to_owned()));
        }
        Ok(())
    }

    /// Before a statement reads `database`: without transactions, a read would miss what was written.
    pub fn may_read(&self, database: &str) -> Result<(), NotAllowed> {
        match &*self.written.lock().expect("written lock poisoned") {
            Some(w) if !w.transactional && w.database == database => Err(NotAllowed::Again(database.to_owned())),
            _ => Ok(()),
        }
    }

    /// Before a write to `database`, which `transactional` says has transactions. Without, it is written
    /// once, at COMMIT, and alone: should another write then fail, it could not be undone.
    pub fn may_write(&self, database: &str, transactional: bool) -> Result<(), NotAllowed> {
        let mut written = self.written.lock().expect("written lock poisoned");
        let Some(before) = &*written else {
            *written = Some(Written { database: database.to_owned(), transactional });
            return Ok(());
        };
        let (first, second) = (before.database.clone(), database.to_owned());
        match (first == second, before.transactional, transactional) {
            (true, true, _) => Ok(()),
            (true, false, _) => Err(NotAllowed::Again(second)),
            (false, false, _) => Err(NotAllowed::Alone(first.clone(), second, first)),
            (false, true, false) => Err(NotAllowed::Alone(first, second.clone(), second)),
            (false, true, true) => Err(NotAllowed::TwoPhase(first, second)),
        }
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
    connector: Arc<Connector>,
    begun: OnceCell<Begun>,
}

impl Transaction {
    async fn begun(&self) -> Result<&Begun> {
        self.begun.get_or_try_init(|| Begun::new(&self.connector)).await
    }

    pub async fn run<T>(
        &self,
        statement: impl AsyncFnOnce(&tokio_postgres::Client) -> Result<T, tokio_postgres::Error>,
    ) -> Result<T> {
        self.begun().await?.run(statement).await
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

/// The rows of `sql`, in `transaction` or on a pooled connection.
pub fn stream(
    connector: &Arc<Connector>,
    transaction: Option<&Arc<Transaction>>,
    sql: String,
    schema: SchemaRef,
    tables: Arc<Tables>,
) -> BoxStream<'static, Result<RecordBatch>> {
    match transaction {
        Some(transaction) => stream_in(Arc::clone(transaction), sql, schema, tables).boxed(),
        None => stream_alone(Arc::clone(connector), sql, schema, tables).boxed(),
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
