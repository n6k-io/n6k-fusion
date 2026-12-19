//! Running SQL on MySQL connections: a read alone on one of the pool's, or a client's transaction on one of its own.
//! A connection runs one statement at a time, so a read in a transaction is read whole before the next can run.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, BinaryArray, LargeBinaryArray, RecordBatch, RecordBatchOptions, StringArray};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{DataType, Field, SchemaRef};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use futures::StreamExt;
use futures::stream::BoxStream;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Pool, Row, Value};
use n6k_fusion_core::error::{ErrorKind, ProviderError};
use n6k_fusion_core::{memory, transaction};
use tokio::sync::mpsc::{self, Sender};
use tokio::sync::{Mutex as AsyncMutex, OnceCell};

const BATCH_ROWS: usize = 2048;

pub fn my_error(e: mysql_async::Error) -> DataFusionError {
    match e {
        mysql_async::Error::Server(said) => {
            let kind = match (said.state.get(..2), said.code) {
                (Some("23"), _) => ErrorKind::Constraint,
                (Some("40"), _) | (_, 1205 | 1213) => ErrorKind::Transaction,
                _ => ErrorKind::Upstream,
            };
            ProviderError::of(kind, format!("mysql said: {} (error {})", said.message, said.code))
        }
        mysql_async::Error::Io(e) => {
            log::warn!(target: "n6k_fusion", "a connection to MySQL was lost: {e}");
            ProviderError::of(ErrorKind::Down, "its MySQL database cannot be reached")
        }
        other => ProviderError::of(ErrorKind::Other, format!("mysql: {other}")),
    }
}

fn lost(e: impl std::fmt::Display) -> DataFusionError {
    DataFusionError::Internal(format!("a mysql read ended: {e}"))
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
            return Err(DataFusionError::Internal("a write in a transaction begun for a read".to_owned()));
        };
        let begin = async || {
            let mut conn = self.pool.get_conn().await.map_err(my_error)?;
            conn.query_drop("START TRANSACTION").await.map_err(my_error)?;
            Ok::<_, DataFusionError>(AsyncMutex::new(conn))
        };
        begun.get_or_try_init(begin).await
    }
}

#[async_trait]
impl transaction::Transaction for Transaction {
    async fn commit(&self) -> Result<()> {
        match self.begun.as_ref().and_then(OnceCell::get) {
            Some(conn) => conn.lock().await.query_drop("COMMIT").await.map_err(my_error),
            None => Ok(()),
        }
    }
}

/// The rows of `sql`, as `schema`, a batch at a time. Those last read are counted in the memory of the client this is
/// called for.
pub fn stream(
    transaction: Arc<Transaction>,
    sql: String,
    schema: SchemaRef,
) -> BoxStream<'static, Result<RecordBatch>> {
    let (last, ahead) = (memory::reservation("rows from mysql"), memory::reservation("rows read ahead from mysql"));
    let (send, receive) = mpsc::channel::<Result<RecordBatch>>(1);
    tokio::spawn(async move {
        let read = match &transaction.begun {
            Some(_) => read_in(&transaction, &sql, &schema, &send, &ahead).await,
            None => read_alone(&transaction.pool, &sql, &schema, &send).await,
        };
        if let Err(error) = read {
            let _ = send.send(Err(error)).await;
        }
    });
    futures::stream::unfold((receive, last), |(mut receive, last)| async move {
        let batch = receive.recv().await?;
        last.free();
        let batch = batch.and_then(|batch| {
            last.try_grow(batch.get_array_memory_size())?;
            Ok(batch)
        });
        Some((batch, (receive, last)))
    })
    .boxed()
}

async fn read_alone(pool: &Pool, sql: &str, schema: &SchemaRef, send: &Sender<Result<RecordBatch>>) -> Result<()> {
    let mut conn = pool.get_conn().await.map_err(my_error)?;
    let mut result = conn.query_iter(sql).await.map_err(my_error)?;
    let mut rows = Vec::new();
    while let Some(row) = result.next().await.map_err(my_error)? {
        rows.push(row);
        if rows.len() == BATCH_ROWS && send.send(decoded(&std::mem::take(&mut rows), schema)).await.is_err() {
            return Ok(());
        }
    }
    if !rows.is_empty() {
        let _ = send.send(decoded(&rows, schema)).await;
    }
    Ok(())
}

/// Reads all, counted in `ahead`, then lets the connection go before any is sent.
async fn read_in(
    transaction: &Transaction,
    sql: &str,
    schema: &SchemaRef,
    send: &Sender<Result<RecordBatch>>,
    ahead: &MemoryReservation,
) -> Result<()> {
    let mut batches = Vec::new();
    {
        let mut conn = transaction.begun().await?.lock().await;
        let mut result = conn.query_iter(sql).await.map_err(my_error)?;
        let mut rows = Vec::new();
        while let Some(row) = result.next().await.map_err(my_error)? {
            rows.push(row);
            if rows.len() == BATCH_ROWS {
                let batch = decoded(&std::mem::take(&mut rows), schema)?;
                ahead.try_grow(batch.get_array_memory_size())?;
                batches.push(batch);
            }
        }
        if !rows.is_empty() {
            batches.push(decoded(&rows, schema)?);
        }
    }
    for batch in batches {
        if send.send(Ok(batch)).await.is_err() {
            break;
        }
    }
    Ok(())
}

/// MySQL sends each value as text, but those of binary columns, which are their bytes.
fn decoded(rows: &[Row], schema: &SchemaRef) -> Result<RecordBatch> {
    let columns = schema.fields().iter().enumerate().map(|(at, field)| column(rows, at, field));
    let columns = columns.collect::<Result<Vec<_>>>()?;
    let count = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    Ok(RecordBatch::try_new_with_options(Arc::clone(schema), columns, &count)?)
}

fn column(rows: &[Row], at: usize, field: &Field) -> Result<ArrayRef> {
    let values = rows.iter().map(|row| match row.as_ref(at) {
        None | Some(Value::NULL) => Ok(None),
        Some(Value::Bytes(bytes)) => Ok(Some(bytes.as_slice())),
        Some(other) => Err(lost(format!("column {:?} came as {other:?}", field.name()))),
    });
    let values = values.collect::<Result<Vec<_>>>()?;
    match field.data_type() {
        DataType::Binary => Ok(Arc::new(BinaryArray::from(values))),
        DataType::LargeBinary => Ok(Arc::new(LargeBinaryArray::from(values))),
        to => {
            let texts = values.into_iter().map(|value| value.map(std::str::from_utf8).transpose());
            let texts: StringArray =
                texts.collect::<Result<_, _>>().map_err(|_| lost(format!("column {:?} is not UTF-8", field.name())))?;
            let options = CastOptions { safe: false, ..Default::default() };
            let made = cast_with_options(&texts, to, &options)
                .map_err(|e| DataFusionError::Execution(format!("column {:?}: {e}", field.name())))?;
            Ok(made)
        }
    }
}
