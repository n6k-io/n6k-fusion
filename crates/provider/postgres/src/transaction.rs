//! Running SQL on Postgres connections: alone, or in a client's transaction.

use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use futures::stream::BoxStream;
use futures::{Stream, StreamExt, TryStreamExt};
use n6k_fusion_common::clock::Clock;
use n6k_fusion_common::context;
use n6k_fusion_common::grants;
use n6k_fusion_common::memory::{self, Exhausted, Reservation};
use n6k_fusion_protocol::provider::{Context, Error, ErrorKind};
use tokio::sync::{Mutex as AsyncMutex, OnceCell};
use tokio_postgres::types::private::BytesMut;
use tokio_postgres::types::{Format, IsNull, ToSql, Type as PgType};
use tokio_postgres::{Client, Row, RowStream, Statement};

use crate::connector::{Connector, Pooled, postgres_error};
use crate::sql::Params;
use crate::types::{Encoded, Tables, decode_rows};
use n6k_fusion_sql::Param;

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
    Local(Error),
}

impl From<tokio_postgres::Error> for Failure {
    fn from(e: tokio_postgres::Error) -> Self {
        Self::Postgres(e)
    }
}

impl From<Exhausted> for Failure {
    fn from(e: Exhausted) -> Self {
        Self::Local(e.into())
    }
}

/// A value a statement is given.
#[derive(Debug)]
pub enum Value {
    /// As its text, of whichever type Postgres finds it is to be.
    Text(Option<String>),
    Encoded(Encoded),
}

impl ToSql for Value {
    fn to_sql(&self, of: &PgType, out: &mut BytesMut) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        match self {
            Self::Text(None) => Ok(IsNull::Yes),
            Self::Text(Some(text)) => {
                out.extend_from_slice(text.as_bytes());
                Ok(IsNull::No)
            }
            Self::Encoded(encoded) => encoded.to_sql(of, out),
        }
    }

    fn accepts(_: &PgType) -> bool {
        true
    }

    fn encode_format(&self, _: &PgType) -> Format {
        match self {
            Self::Text(_) => Format::Text,
            Self::Encoded(_) => Format::Binary,
        }
    }

    tokio_postgres::types::to_sql_checked!();
}

/// SQL, and the values it is given beside it.
pub struct Sql {
    pub text: String,
    values: Vec<Value>,
}

impl Sql {
    /// Its `$name`s are of `context`, which is checked to have them.
    pub fn new(text: String, params: Params, context: &Context) -> Result<Self, Error> {
        let value = |param: Param<Encoded>| match param {
            Param::Given(encoded) => Ok(Value::Encoded(encoded)),
            Param::Named(name) => match grants::text_of(context, &name) {
                Some(text) => Ok(Value::Text(text)),
                None => Err(grants::unmet(&name)),
            },
        };
        let values = params.into_inner().into_iter().map(value).collect::<Result<_, _>>()?;
        Ok(Self { text, values })
    }

    pub async fn prepare(&self, client: &Client) -> Result<Statement, tokio_postgres::Error> {
        let of = |value: &Value| match value {
            Value::Text(_) => PgType::UNKNOWN,
            Value::Encoded(encoded) => encoded.data_type.clone(),
        };
        client.prepare_typed(&self.text, &self.values.iter().map(of).collect::<Vec<_>>()).await
    }

    fn values(&self) -> impl ExactSizeIterator<Item = &(dyn ToSql + Sync)> {
        self.values.iter().map(|value| value as _)
    }

    pub async fn query(&self, client: &Client) -> Result<RowStream, tokio_postgres::Error> {
        client.query_raw(&self.prepare(client).await?, self.values()).await
    }
}

fn row_bytes(row: &Row) -> usize {
    row.raw_size_bytes() + ROW_BYTES
}

/// What a query answers, counted in `held` as it arrives.
pub async fn collected(rows: RowStream, held: &Reservation) -> Result<Vec<Row>, Failure> {
    let mut rows = pin!(rows);
    let mut all = Vec::new();
    while let Some(row) = rows.try_next().await? {
        held.try_grow(row_bytes(&row))?;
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

    async fn begin_once(&self) -> Result<&Begun, Error> {
        let Some(begun) = &self.begun else {
            return Err(Error::new(ErrorKind::Internal, "a write in a transaction begun for a read"));
        };
        begun.get_or_try_init(|| Begun::begin(&self.connector)).await
    }

    pub async fn run<T, E: Into<Failure>>(
        &self,
        statement: impl AsyncFnOnce(&Client) -> Result<T, E>,
    ) -> Result<T, Error> {
        self.begin_once().await?.run(statement).await
    }

    pub async fn commit(&self) -> Result<(), Error> {
        match self.begun.as_ref().and_then(OnceCell::get) {
            Some(begun) => begun.commit().await,
            None => Ok(()),
        }
    }
}

struct Begun {
    connector: Arc<Connector>,
    client: Client,
    /// Held for each statement: tokio-postgres can stall when results are read side by side.
    statement: AsyncMutex<()>,
    /// A statement was sent whose end has not been seen.
    running: AtomicBool,
    cursors: AtomicU64,
}

impl Begun {
    async fn begin(connector: &Arc<Connector>) -> Result<Self, Error> {
        let begun = Self {
            connector: Arc::clone(connector),
            client: connector.connect_dedicated("n6k-fusion transaction").await?,
            statement: AsyncMutex::new(()),
            running: AtomicBool::new(false),
            cursors: AtomicU64::new(0),
        };
        // A cursor is planned to return a tenth of its rows soon; these are read whole.
        let begin = "BEGIN ISOLATION LEVEL REPEATABLE READ; SET LOCAL cursor_tuple_fraction = 1";
        begun.run(async |client| client.batch_execute(begin).await).await?;
        Ok(begun)
    }

    async fn run<T, E: Into<Failure>>(&self, statement: impl AsyncFnOnce(&Client) -> Result<T, E>) -> Result<T, Error> {
        let _alone = self.statement.lock().await;
        self.running.store(true, Ordering::SeqCst);
        match statement(&self.client).await.map_err(Into::into) {
            Err(Failure::Local(error)) => Err(error),
            Err(Failure::Postgres(error)) => {
                self.running.store(false, Ordering::SeqCst);
                Err(postgres_error(error))
            }
            Ok(done) => {
                self.running.store(false, Ordering::SeqCst);
                Ok(done)
            }
        }
    }

    /// Postgres answers the `COMMIT` of an aborted transaction with `ROLLBACK`, and no error. Any other statement in it
    /// is one.
    async fn commit(&self) -> Result<(), Error> {
        let done = self.run(async |client| client.batch_execute("SELECT 1; COMMIT").await).await;
        done.map_err(|error| match error.kind {
            ErrorKind::Down => {
                let lost = "the connection to Postgres was lost during COMMIT: what was written there may or may not be \
                            saved";
                Error::new(ErrorKind::Unavailable, lost)
            }
            _ => error,
        })
    }
}

impl Drop for Begun {
    /// Postgres notices a closed connection only between statements, so one still running is cancelled.
    fn drop(&mut self) {
        if *self.running.get_mut() {
            self.connector.cancel(&self.client);
        }
    }
}

/// How the rows of a read are taken for those a client is sent.
#[derive(Clone)]
pub struct Shape {
    pub schema: SchemaRef,
    pub tables: Arc<Tables>,
}

impl Shape {
    fn batch(&self, rows: &[Row]) -> Result<RecordBatch, Error> {
        decode_rows(rows, &self.schema, &self.tables)
    }
}

type Batches = BoxStream<'static, Result<RecordBatch, Error>>;

/// The rows of `sql`. Those last read are counted in the memory of the client this is called for.
pub fn stream(transaction: Arc<Transaction>, sql: Sql, shape: Shape) -> Batches {
    let (held, clock) = (memory::reservation(), context::clock());
    match transaction.begun {
        Some(_) => stream_in(transaction, sql, shape, held).boxed(),
        None => stream_alone(Arc::clone(&transaction.connector), sql, shape, held, clock).boxed(),
    }
}

struct Cursor {
    transaction: Arc<Transaction>,
    name: String,
    held: Reservation,
    /// How many rows are asked for next, and the statement that does, where it is there already.
    count: usize,
    fetch: Option<Statement>,
}

/// The rows of `sql` in a transaction, through a cursor: other statements can run between its batches.
fn stream_in(
    transaction: Arc<Transaction>,
    sql: Sql,
    shape: Shape,
    held: Reservation,
) -> impl Stream<Item = Result<RecordBatch, Error>> + Send {
    futures::stream::once(async move {
        let begun = transaction.begin_once().await?;
        let name = format!("n6k_{}", begun.cursors.fetch_add(1, Ordering::SeqCst));
        let declare = Sql { text: format!("DECLARE {name} NO SCROLL CURSOR FOR {}", sql.text), values: sql.values };
        let declared = begun.run(async |client| -> Result<(), tokio_postgres::Error> {
            let mut none = pin!(declare.query(client).await?);
            while none.try_next().await?.is_some() {}
            Ok(())
        });
        declared.await?;
        let cursor = Cursor { transaction, name, held, count: FIRST_ROWS, fetch: None };
        Ok::<_, Error>(futures::stream::try_unfold(Some(cursor), move |cursor| {
            let shape = shape.clone();
            async move {
                let Some(mut cursor) = cursor else { return Ok(None) };
                cursor.held.try_resize(0)?;
                let begun = cursor.transaction.begin_once().await?;
                let Cursor { name, held, count, fetch, .. } = &cursor;
                let (rows, fetch) = begun
                    .run(async |client| {
                        let fetch = match fetch {
                            Some(fetch) => fetch.clone(),
                            None => client.prepare(&format!("FETCH {count} FROM {name}")).await?,
                        };
                        let rows = client.query_raw(&fetch, std::iter::empty::<&(dyn ToSql + Sync)>()).await?;
                        let rows = collected(rows, held).await?;
                        if rows.len() < *count {
                            client.batch_execute(&format!("CLOSE {name}")).await?;
                        }
                        Ok::<_, Failure>((rows, fetch))
                    })
                    .await?;
                let batch = shape.batch(&rows)?;
                if rows.len() < cursor.count {
                    return Ok(Some((batch, None)));
                }
                let next = (READ_BYTES / (cursor.held.size() / cursor.count).max(1)).clamp(1, CURSOR_ROWS);
                cursor.fetch = (next == cursor.count).then_some(fetch);
                cursor.count = next;
                Ok(Some((batch, Some(cursor))))
            }
        }))
    })
    .try_flatten()
}

/// A connection whose query is abandoned unless it is `finished`.
struct Running {
    connector: Arc<Connector>,
    client: Pooled,
    finished: bool,
}

impl Drop for Running {
    fn drop(&mut self) {
        if !self.finished {
            self.client.retire(&self.connector);
        }
    }
}

fn stream_alone(
    connector: Arc<Connector>,
    sql: Sql,
    shape: Shape,
    held: Reservation,
    clock: Arc<Clock>,
) -> impl Stream<Item = Result<RecordBatch, Error>> + Send {
    futures::stream::once(async move {
        let place = clock.queue_for(connector.place()).await?;
        let client = connector.connect_in(place).await?;
        let running = Running { connector, client, finished: false };
        let rows = sql.query(&running.client).await.map_err(postgres_error)?;
        let state = (running, Box::pin(rows), held);
        Ok::<_, Error>(futures::stream::try_unfold(state, move |(mut running, mut rows, mut held)| {
            let shape = shape.clone();
            async move {
                if running.finished {
                    return Ok(None);
                }
                held.try_resize(0)?;
                let mut batch = Vec::new();
                while batch.len() < BATCH_ROWS && held.size() < READ_BYTES {
                    let Some(row) = rows.try_next().await.map_err(postgres_error)? else {
                        running.finished = true;
                        break;
                    };
                    held.try_grow(row_bytes(&row))?;
                    batch.push(row);
                }
                if batch.is_empty() {
                    return Ok(None);
                }
                Ok(Some((shape.batch(&batch)?, (running, rows, held))))
            }
        }))
    })
    .try_flatten()
}
