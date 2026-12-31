//! Running SQL on MySQL connections: a read alone on one of the pool's, or a client's transaction on one of its own.
//! A connection sends one result at a time, so a read in a transaction is of a cursor: others can run between its batches.

use std::borrow::Cow;
use std::num::NonZeroU32;
use std::sync::Arc;

use arrow::array::{ArrayRef, BinaryArray, LargeBinaryArray, RecordBatch, RecordBatchOptions, StringArray};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{DataType, Field, SchemaRef};
use futures::StreamExt;
use futures::stream::BoxStream;
use mysql_async::consts::ColumnType;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Cursor, Pool, Row, Value};
use n6k_fusion_common::memory::{self, Reservation};
use n6k_fusion_common::types::Columns;
use n6k_fusion_protocol::provider::{Error, ErrorKind};
use tokio::sync::mpsc::{self, Sender};
use tokio::sync::{Mutex as AsyncMutex, OnceCell};

const BATCH_ROWS: usize = 2048;
/// Before it is known how wide the rows are.
const FIRST_ROWS: usize = 64;
/// What is read at once, unless one row is larger.
const READ_BYTES: usize = 2 << 20;

type Result<T> = std::result::Result<T, Error>;

pub fn my_error(e: mysql_async::Error) -> Error {
    match e {
        mysql_async::Error::Server(said) => {
            let kind = match (said.state.get(..2), said.code) {
                (Some("23"), _) => ErrorKind::Constraint,
                (Some("40"), _) | (_, 1205 | 1213) => ErrorKind::Transaction,
                _ => ErrorKind::Upstream,
            };
            Error::new(kind, format!("mysql said: {} (error {})", said.message, said.code))
        }
        mysql_async::Error::Io(e) => {
            log::warn!(target: "n6k_fusion", "a connection to MySQL was lost: {e}");
            Error::new(ErrorKind::Down, "its MySQL database cannot be reached")
        }
        other => Error::new(ErrorKind::Other, format!("mysql: {other}")),
    }
}

fn lost(e: impl std::fmt::Display) -> Error {
    Error::new(ErrorKind::Internal, format!("a mysql read ended: {e}"))
}

pub struct Transaction {
    pool: Pool,
    /// `None` for one read, which runs on a pooled connection.
    begun: Option<OnceCell<AsyncMutex<Conn>>>,
}

impl Transaction {
    pub fn new(pool: &Pool, single_read: bool) -> Self {
        Self { pool: pool.clone(), begun: (!single_read).then(OnceCell::new) }
    }

    /// Its connection, once its transaction has begun. Returned to the pool without a `COMMIT`, it is reset, which rolls
    /// it back.
    async fn begun(&self) -> Result<&AsyncMutex<Conn>> {
        let Some(begun) = &self.begun else {
            return Err(Error::new(ErrorKind::Internal, "a write in a transaction begun for a read"));
        };
        let begin = async || {
            let mut conn = self.pool.get_conn().await.map_err(my_error)?;
            let begin = "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; START TRANSACTION";
            conn.query_drop(begin).await.map_err(my_error)?;
            Ok::<_, Error>(AsyncMutex::new(conn))
        };
        begun.get_or_try_init(begin).await
    }
}

impl Transaction {
    pub async fn commit(&self) -> Result<()> {
        match self.begun.as_ref().and_then(OnceCell::get) {
            Some(conn) => conn.lock().await.query_drop("COMMIT").await.map_err(my_error),
            None => Ok(()),
        }
    }
}

/// Rows, and the memory they are counted in.
type Counted = (RecordBatch, Reservation);

/// The rows of `sql`, given `values`, as `schema`, a batch at a time. Those last read are counted in the memory of the
/// client this is called for.
pub fn stream(
    transaction: Arc<Transaction>,
    sql: String,
    values: Vec<Value>,
    schema: SchemaRef,
) -> BoxStream<'static, Result<RecordBatch>> {
    let (send, receive) = mpsc::channel::<Result<Counted>>(1);
    let mut reading = Reading { schema, held: memory::reservation(), rows: Vec::new(), send };
    tokio::spawn(async move {
        let read = match &transaction.begun {
            Some(_) => read_in(&transaction, &sql, &values, &mut reading).await,
            None => read_alone(&transaction.pool, &sql, &values, &mut reading).await,
        };
        if let Err(error) = read {
            let _ = reading.send.send(Err(error)).await;
        }
    });
    futures::stream::unfold((receive, None), |(mut receive, last)| async move {
        drop(last);
        match receive.recv().await? {
            Ok((batch, held)) => Some((Ok(batch), (receive, Some(held)))),
            Err(error) => Some((Err(error), (receive, None))),
        }
    })
    .boxed()
}

fn row_bytes(row: &Row) -> usize {
    let bytes = |at| match row.as_ref(at) {
        Some(Value::Bytes(bytes)) => bytes.len(),
        _ => 0,
    };
    size_of::<Row>() + (0..row.len()).map(|at| size_of::<Value>() + bytes(at)).sum::<usize>()
}

struct Reading {
    schema: SchemaRef,
    /// Counts `rows`.
    held: Reservation,
    rows: Vec<Row>,
    send: Sender<Result<Counted>>,
}

impl Reading {
    fn add(&mut self, row: Row) -> Result<()> {
        self.held.try_grow(row_bytes(&row))?;
        self.rows.push(row);
        Ok(())
    }

    /// Sends `rows`. Whether they are still read.
    async fn flush(&mut self) -> Result<bool> {
        if self.rows.is_empty() {
            return Ok(true);
        }
        let batch = decoded(&self.rows, &self.schema)?;
        self.rows.clear();
        let bytes = batch.get_array_memory_size();
        self.held.try_resize(bytes)?;
        let held = self.held.split(bytes);
        Ok(self.send.send(Ok((batch, held))).await.is_ok())
    }
}

/// Sets what the statement's parameters stand for: each a variable of the session.
async fn set(conn: &mut Conn, values: &[Value]) -> Result<()> {
    if values.is_empty() {
        return Ok(());
    }
    let each: Vec<String> = (1..=values.len()).map(|n| format!("{} = ?", crate::sql::variable(n))).collect();
    conn.exec_drop(format!("SET {}", each.join(", ")), values.to_vec()).await.map_err(my_error)
}

async fn read_alone(pool: &Pool, sql: &str, values: &[Value], reading: &mut Reading) -> Result<()> {
    let mut conn = pool.get_conn().await.map_err(my_error)?;
    set(&mut conn, values).await?;
    let mut result = conn.query_iter(sql).await.map_err(my_error)?;
    while let Some(row) = result.next().await.map_err(my_error)? {
        reading.add(row)?;
        if (reading.rows.len() == BATCH_ROWS || reading.held.size() >= READ_BYTES) && !reading.flush().await? {
            return Ok(());
        }
    }
    reading.flush().await.map(drop)
}

/// Holds the connection only while it opens the cursor, for each fetch, and to close it.
async fn read_in(transaction: &Transaction, sql: &str, values: &[Value], reading: &mut Reading) -> Result<()> {
    let conn = transaction.begun().await?;
    let mut cursor = {
        let mut conn = conn.lock().await;
        set(&mut conn, values).await?;
        conn.open_cursor(sql, ()).await.map_err(my_error)?
    };
    let read = fetched(conn, &mut cursor, reading).await;
    let closed = conn.lock().await.close_cursor(cursor).await.map_err(my_error);
    read.and(closed)
}

async fn fetched(conn: &AsyncMutex<Conn>, cursor: &mut Cursor, reading: &mut Reading) -> Result<()> {
    let mut count = FIRST_ROWS;
    loop {
        // Read only once there is room for it.
        if reading.send.reserve().await.is_err() {
            return Ok(());
        }
        {
            let mut conn = conn.lock().await;
            let asked = NonZeroU32::new(count as u32).expect("it is at least one");
            let mut result = conn.fetch_cursor(cursor, asked).await.map_err(my_error)?;
            while let Some(row) = result.next().await.map_err(my_error)? {
                reading.add(row)?;
            }
        }
        let is_last = reading.rows.len() < count;
        let next = (READ_BYTES / (reading.held.size() / count).max(1)).clamp(1, BATCH_ROWS);
        if !reading.flush().await? || is_last {
            return Ok(());
        }
        count = next;
    }
}

/// Of a cursor, each value is of its column's type. Otherwise it is text, but those of binary columns, which are their
/// bytes.
fn decoded(rows: &[Row], schema: &SchemaRef) -> Result<RecordBatch> {
    let columns = schema.fields().iter().enumerate().map(|(at, field)| column(rows, at, field));
    let columns = columns.collect::<Result<Vec<_>>>()?;
    let count = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    let batch = RecordBatch::try_new_with_options(Arc::clone(schema), columns, &count).map_err(lost)?;
    Ok(Columns::of_table(schema).fit(&batch)?)
}

/// As MySQL sends it as text; `None` for a type that no column is served as.
fn as_text(value: &Value, of: ColumnType) -> Option<Cow<'_, [u8]>> {
    let text = match value {
        Value::Bytes(bytes) => return Some(Cow::Borrowed(bytes)),
        Value::Int(number) => number.to_string(),
        Value::UInt(number) => number.to_string(),
        Value::Float(number) => number.to_string(),
        Value::Double(number) => number.to_string(),
        Value::Date(year, month, day, ..) if of == ColumnType::MYSQL_TYPE_DATE => {
            format!("{year:04}-{month:02}-{day:02}")
        }
        Value::Date(year, month, day, hour, minute, second, micros) => {
            format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{micros:06}")
        }
        Value::NULL | Value::Time(..) => return None,
    };
    Some(Cow::Owned(text.into_bytes()))
}

fn column(rows: &[Row], at: usize, field: &Field) -> Result<ArrayRef> {
    let values = rows.iter().map(|row| match row.as_ref(at) {
        None | Some(Value::NULL) => Ok(None),
        Some(value) => match as_text(value, row.columns_ref()[at].column_type()) {
            Some(text) => Ok(Some(text)),
            None => Err(lost(format!("column {:?} is of a type that is not served", field.name()))),
        },
    });
    let values = values.collect::<Result<Vec<_>>>()?;
    let values: Vec<Option<&[u8]>> = values.iter().map(Option::as_deref).collect();
    match field.data_type() {
        DataType::Binary => Ok(Arc::new(BinaryArray::from(values))),
        DataType::LargeBinary => Ok(Arc::new(LargeBinaryArray::from(values))),
        to => {
            let texts = values.into_iter().map(|value| value.map(std::str::from_utf8).transpose());
            let texts: StringArray = texts
                .collect::<std::result::Result<_, _>>()
                .map_err(|_| lost(format!("column {:?} is not UTF-8", field.name())))?;
            let options = CastOptions { safe: false, ..Default::default() };
            let made = cast_with_options(&texts, to, &options)
                .map_err(|e| Error::new(ErrorKind::Conversion, format!("column {:?}: {e}", field.name())))?;
            Ok(made)
        }
    }
}
