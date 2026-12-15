use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use datafusion::arrow::array::{ArrayRef, Int64Array, new_null_array};
use datafusion::arrow::compute::{CastOptions, cast, cast_with_options};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::logical_expr::{Expr, LogicalPlanBuilder};
use datafusion_substrait::logical_plan::consumer::from_substrait_plan;
use datafusion_substrait::substrait::proto::Plan;
use futures::StreamExt;
use serde_json::Value as Json;
use tokio::sync::Semaphore;
use tokio::sync::mpsc::UnboundedReceiver;

use crate::error::LinkError;
use crate::pending::{Change, Pending, PendingWrite, apply, commit};
use crate::plan::{
    Verb, WriteSpec, catalogs_read, expressions_of_write, null_aware_in, readable, rows_of_write, unwrap_slices,
    write_of,
};
use crate::security::{Reachable, check_logical, check_plan};
use crate::session::session;
use crate::stream::{
    CONTROL_STREAM, CROSSING_DONE, Incoming, MAX_FRAME_ROWS, Outbound, PlanFrame, link_end, slice_stream,
    split_payload, stream_credit, stream_data_frames, stream_end, stream_payload,
};
use n6k_fusion_core::database::{Database, DirectWriter};
use n6k_fusion_core::transaction::Transactions;

/// Crossing names result columns by position.
fn positional(batch: &RecordBatch) -> Result<RecordBatch, LinkError> {
    let fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| f.as_ref().clone().with_name(format!("c{i}")))
        .collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), batch.columns().to_vec())
        .map_err(|e| LinkError::invalid_input(e.to_string()))
}

/// The fields of `schema` that `columns` name, in its order.
fn only(schema: &SchemaRef, columns: &[String]) -> Result<SchemaRef, LinkError> {
    for column in columns {
        schema.field_with_name(column).map_err(|e| LinkError::invalid_input(e.to_string()))?;
    }
    let fields: Vec<_> = schema.fields().iter().filter(|f| columns.contains(f.name())).cloned().collect();
    if fields.len() != columns.len() || fields.is_empty() {
        return Err(LinkError::invalid_input("an INSERT names each column it sets once"));
    }
    // A null where the upstream has none is for it to refuse.
    Ok(Arc::new(Schema::new(fields.iter().map(|f| f.as_ref().clone().with_nullable(true)).collect::<Vec<_>>())))
}

/// The client's rows for `set_columns`, laid out as `target`: other columns are null.
fn to_target(batch: &RecordBatch, set_columns: &[String], target: &SchemaRef) -> Result<RecordBatch, LinkError> {
    if batch.num_columns() != set_columns.len() {
        return Err(LinkError::invalid_input(format!(
            "{} columns arrived for {} set columns",
            batch.num_columns(),
            set_columns.len()
        )));
    }
    let columns = target
        .fields()
        .iter()
        .map(|field| match set_columns.iter().position(|c| c == field.name()) {
            Some(i) => cast_with_options(batch.column(i), field.data_type(), &CastOptions { safe: false, ..Default::default() })
                .map_err(|e| LinkError::invalid_input(e.to_string())),
            None => Ok(new_null_array(field.data_type(), batch.num_rows())),
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new_with_options(
        Arc::clone(target),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| LinkError::invalid_input(e.to_string()))
}

pub struct Statement {
    pub ns: i64,
    pub link: i64,
    pub catalog: String,
    pub frame: PlanFrame,
    pub database: Arc<dyn Database>,
    /// The other databases open on the socket, which a plan may also name (`catalog_plans`).
    pub others: Vec<(String, Arc<dyn Database>)>,
    /// One per slice, for its first result stream: the only one that carries rows.
    pub credits: Vec<Arc<Semaphore>>,
    pub incoming: UnboundedReceiver<Incoming>,
    pub pending: Pending,
    pub transactions: Arc<Transactions>,
    /// The link has run another statement before this one.
    pub continues: bool,
    /// This statement has written through a `DirectWriter`.
    pub wrote: AtomicBool,
    /// Set just before this statement sends the link's `LINK_END`.
    pub link_ended: Arc<AtomicBool>,
    pub outbound: Outbound,
}

impl Statement {
    pub async fn run(self) {
        let (ns, link) = (self.ns, self.link);
        let outbound = self.outbound.clone();
        let link_ended = Arc::clone(&self.link_ended);
        let transactions = Arc::clone(&self.transactions);
        if let Err(error) = self.execute().await {
            transactions.roll_back();
            link_ended.store(true, Ordering::SeqCst);
            let _ = outbound.send(link_end(ns, link, Some(&error)));
        }
    }

    fn send(&self, frame: Vec<u8>) -> Result<(), LinkError> {
        self.outbound.send(frame).map_err(|_| LinkError::invalid_input("socket closed"))
    }

    /// `None` for a statement that is all of its client's transaction.
    fn transactions(&self) -> Option<&Transactions> {
        (!self.frame.ends_transaction || !self.transactions.is_empty()).then_some(&self.transactions)
    }

    /// Own database first: the session's default catalog.
    fn databases(&self) -> Vec<(String, Arc<dyn Database>)> {
        let mut all = vec![(self.catalog.clone(), Arc::clone(&self.database))];
        all.extend(self.others.iter().cloned());
        all
    }

    /// The database a write names, of those open on the socket.
    fn written(&self, write: &WriteSpec) -> Result<(String, Arc<dyn Database>), LinkError> {
        let catalog = write.catalog.as_ref().unwrap_or(&self.catalog);
        self.databases()
            .into_iter()
            .find(|(name, _)| name == catalog)
            .ok_or_else(|| LinkError::permission(format!("n6k-fusion refuses a write to the catalog {catalog:?}")))
    }

    fn reachable(&self) -> Reachable<'_> {
        Reachable {
            catalog: &self.catalog,
            tables: self
                .databases()
                .into_iter()
                .flat_map(|(catalog, database)| {
                    database.tables().into_iter().map(move |t| (catalog.clone(), t.schema, t.name))
                })
                .collect(),
        }
    }
    async fn execute(mut self) -> Result<(), LinkError> {
        self.transactions.check()?;
        let [slice] = self.frame.slices[..] else {
            return Err(LinkError::not_implemented("n6k-fusion serves one slice per statement"));
        };
        let mut json: Json =
            serde_json::from_str(&self.frame.plan).map_err(|e| LinkError::invalid_input(format!("plan: {e}")))?;
        readable(&mut json)?;
        check_plan(&json, &self.reachable())?;
        for catalog in catalogs_read(&json, &self.catalog) {
            self.transactions.may_read(catalog)?;
        }
        for k in 1..self.frame.streams {
            self.send(stream_end(self.ns, self.link, slice_stream(slice, false, k)))?;
        }
        match write_of(&json)? {
            Some(write) if write.verb == Verb::Insert => self.insert(slice, write).await?,
            Some(write) => self.change_rows(slice, &json, write).await?,
            None => self.read(slice, json).await?,
        }
        self.end_statement().await
    }

    /// UPDATE or DELETE. Without a `DirectWriter`, reads the rows it names, as DataFusion would any plan, then
    /// holds their keys (and, for UPDATE, new values) until COMMIT.
    async fn change_rows(&self, slice: i64, json: &Json, write: WriteSpec) -> Result<(), LinkError> {
        let (catalog, database) = self.written(&write)?;
        let name = format!("{}.{}", write.schema, write.table);
        let table = database
            .table(&write.schema, &write.table)
            .ok_or_else(|| LinkError::invalid_input(format!("no table {name}")))?;
        let verb = write.verb.name();
        if let Some(writer) = database.direct_writer(&write.schema, &write.table, verb) {
            self.transactions.may_write(&catalog, database.transactional())?;
            let count = self.change_directly(json, &write, &table.arrow_schema, &*database, &*writer).await?;
            return self.send_count(slice, count).await;
        }
        let change = match write.verb {
            Verb::Update => Change::Update(
                database
                    .updater(&write.schema, &write.table)
                    .ok_or_else(|| LinkError::permission(format!("{name} does not take updates")))?,
                write.set_columns.clone(),
            ),
            _ => Change::Delete(
                database
                    .deleter(&write.schema, &write.table)
                    .ok_or_else(|| LinkError::permission(format!("{name} does not take deletes")))?,
            ),
        };
        if table.primary_keys.is_empty() {
            return Err(LinkError::not_implemented(format!(
                "n6k-fusion writes rows by primary key, and {name} has no primary key"
            )));
        }
        if write.set_columns.iter().any(|c| table.primary_keys.contains(c)) {
            return Err(LinkError::not_implemented("n6k-fusion does not serve an UPDATE of a primary key yet"));
        }
        self.transactions.may_write(&catalog, database.transactional())?;
        let target = Arc::clone(&table.arrow_schema);
        let synthetic = rows_of_write(json, &catalog, &write, &target)?;
        check_plan(&synthetic, &self.reachable())?;
        let plan: Plan =
            serde_json::from_value(synthetic).map_err(|e| LinkError::invalid_input(format!("plan: {e}")))?;
        let ctx = session(&self.databases(), self.transactions())?;
        let mut logical = from_substrait_plan(&ctx.state(), &plan).await?;
        check_logical(&logical, &self.reachable())?;
        if let Some(filter) = database.write_filter(&write.schema, &write.table, verb) {
            logical = LogicalPlanBuilder::from(logical).filter(filter)?.build()?;
        }
        let found = ctx.execute_logical_plan(logical).await?.collect().await?;

        let field = |c: &String| -> Result<Field, LinkError> {
            target.field_with_name(c).cloned().map_err(|e| LinkError::invalid_input(e.to_string()))
        };
        let mut out_fields: Vec<Field> = table.primary_keys.iter().map(field).collect::<Result<_, _>>()?;
        if write.verb == Verb::Update {
            out_fields.extend(write.set_columns.iter().map(field).collect::<Result<Vec<_>, _>>()?);
        }
        let out_schema = Arc::new(Schema::new(out_fields));
        let invalid = |e: datafusion::arrow::error::ArrowError| LinkError::invalid_input(e.to_string());
        let mut batches = Vec::new();
        let mut count = 0;
        for batch in found.into_iter().filter(|b| b.num_rows() > 0) {
            count += batch.num_rows();
            let old = |c: &str| batch.schema().index_of(c).map(|i| Arc::clone(batch.column(i))).map_err(invalid);
            let new = |c: &String| -> Result<ArrayRef, LinkError> {
                let i = write.set_columns.iter().position(|s| s == c).expect("a set column");
                let value = batch.column_by_name(&format!("__n6k_value_{i}")).ok_or_else(|| {
                    LinkError::invalid_input(format!("no new value for {c}"))
                })?;
                cast(value, field(c)?.data_type()).map_err(invalid)
            };
            if write.verb == Verb::Update {
                let whole = target
                    .fields()
                    .iter()
                    .map(|f| {
                        if write.set_columns.contains(f.name()) { new(f.name()) } else { old(f.name()) }
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let whole = RecordBatch::try_new(Arc::clone(&target), whole).map_err(invalid)?;
                database
                    .check_write(&write.schema, &write.table, verb, &[whole])
                    .map_err(LinkError::permission)?;
            }
            let mut columns = table.primary_keys.iter().map(|k| old(k)).collect::<Result<Vec<_>, _>>()?;
            if write.verb == Verb::Update {
                columns.extend(write.set_columns.iter().map(new).collect::<Result<Vec<_>, _>>()?);
            }
            batches.push(RecordBatch::try_new(Arc::clone(&out_schema), columns).map_err(invalid)?);
        }
        if count > 0 {
            self.pending.lock().expect("pending lock poisoned").push(PendingWrite {
                table: name,
                change,
                schema: out_schema,
                batches,
            });
        }
        self.send_count(slice, count).await
    }

    async fn change_directly(
        &self,
        json: &Json,
        write: &WriteSpec,
        schema: &SchemaRef,
        database: &dyn Database,
        writer: &dyn DirectWriter,
    ) -> Result<usize, LinkError> {
        let verb = write.verb.name();
        let condition: Vec<Json> = write.condition.iter().cloned().collect();
        let condition = expressions_of_write(json, write, schema, &condition).await?.pop();
        let filters = ["select", verb].map(|verb| database.write_filter(&write.schema, &write.table, verb));
        let reachable: Vec<Expr> = filters.iter().flatten().cloned().collect();
        self.wrote.store(true, Ordering::SeqCst);
        if write.verb == Verb::Delete {
            return Ok(writer.delete(&self.transactions, condition.as_ref(), &reachable).await?);
        }
        let values = expressions_of_write(json, write, schema, &write.values).await?;
        if values.is_empty() || values.len() != write.set_columns.len() {
            return Err(LinkError::invalid_input("an UPDATE gives each column it sets one value"));
        }
        let set: Vec<(String, Expr)> = write.set_columns.iter().cloned().zip(values).collect();
        let policy = filters[1].as_ref();
        writer.update(&self.transactions, &set, condition.as_ref(), &reachable, policy).await?.ok_or_else(|| {
            LinkError::permission(format!("a row breaks the update policy on {}.{}", write.schema, write.table))
        })
    }

    async fn send_count(&self, slice: i64, count: usize) -> Result<(), LinkError> {
        let count_schema = Arc::new(Schema::new(vec![Field::new("c0", DataType::Int64, true)]));
        let count_batch = RecordBatch::try_new(count_schema, vec![Arc::new(Int64Array::from(vec![count as i64]))])
            .map_err(|e| LinkError::invalid_input(e.to_string()))?;
        RowSender::new(self, slice).send(&count_batch).await?;
        self.send(stream_end(self.ns, self.link, slice_stream(slice, false, 0)))
    }

    async fn read(&self, slice: i64, json: Json) -> Result<(), LinkError> {
        let plan: Plan = serde_json::from_value(unwrap_slices(json)?)
            .map_err(|e| LinkError::invalid_input(format!("plan: {e}")))?;
        let ctx = session(&self.databases(), self.transactions())?;
        let logical = from_substrait_plan(&ctx.state(), &plan).await?;
        check_logical(&logical, &self.reachable())?;
        let logical = null_aware_in(logical)?;
        let mut batches = ctx.execute_logical_plan(logical).await?.execute_stream().await?;
        let mut rows = RowSender::new(self, slice);
        while let Some(batch) = batches.next().await {
            rows.send(&positional(&batch?)?).await?;
        }
        self.send(stream_end(self.ns, self.link, slice_stream(slice, false, 0)))
    }

    async fn insert(&mut self, slice: i64, write: WriteSpec) -> Result<(), LinkError> {
        let (catalog, database) = self.written(&write)?;
        let table = database
            .table(&write.schema, &write.table)
            .ok_or_else(|| LinkError::invalid_input(format!("no table {}.{}", write.schema, write.table)))?;
        let direct = database.direct_writer(&write.schema, &write.table, "insert");
        let inserter = database.inserter(&write.schema, &write.table);
        if direct.is_none() && inserter.is_none() {
            return Err(LinkError::permission(format!("{}.{} does not take inserts", write.schema, write.table)));
        }
        let target = match direct {
            Some(_) => only(&table.arrow_schema, &write.set_columns)?,
            None => table.arrow_schema,
        };
        let mut arrow: HashMap<i64, Vec<u8>> = HashMap::new();
        let mut open: usize = self.frame.streams as usize;
        while open > 0 {
            match self.incoming.recv().await {
                Some(Incoming::Data { stream, payload }) => {
                    let (_, rows) = split_payload(&payload)?;
                    arrow.entry(stream).or_default().extend_from_slice(rows);
                    self.send(stream_credit(self.ns, self.link, stream, 1))?;
                }
                Some(Incoming::End { stream }) => {
                    if (0..self.frame.streams).any(|k| slice_stream(slice, true, k) == stream) {
                        open -= 1;
                    }
                }
                None => return Err(LinkError::invalid_input("link closed before its rows ended")),
            }
        }
        // Only now: the statement's own reads, on other links, have fed the rows.
        self.transactions.may_write(&catalog, database.transactional())?;
        let mut batches = Vec::new();
        for bytes in arrow.into_values().filter(|b| !b.is_empty()) {
            let reader = StreamReader::try_new(std::io::Cursor::new(bytes), None)
                .map_err(|e| LinkError::invalid_input(e.to_string()))?;
            for batch in reader {
                let batch = batch.map_err(|e| LinkError::invalid_input(e.to_string()))?;
                batches.push(to_target(&batch, &write.set_columns, &target)?);
            }
        }
        let count = match (direct, inserter) {
            (Some(writer), _) => {
                let policy = database.write_filter(&write.schema, &write.table, "insert");
                self.wrote.store(true, Ordering::SeqCst);
                writer.insert(&self.transactions, &batches, policy.as_ref()).await?.ok_or_else(|| {
                    let name = format!("{}.{}", write.schema, write.table);
                    LinkError::permission(format!("a row breaks the insert policy on {name}"))
                })?
            }
            (None, Some(inserter)) => {
                database.check_write(&write.schema, &write.table, "insert", &batches).map_err(LinkError::permission)?;
                let count = batches.iter().map(RecordBatch::num_rows).sum();
                self.pending.lock().expect("pending lock poisoned").push(PendingWrite {
                    table: format!("{}.{}", write.schema, write.table),
                    change: Change::Insert(inserter),
                    schema: target,
                    batches,
                });
                count
            }
            (None, None) => unreachable!("refused above"),
        };
        self.send_count(slice, count).await?;
        for k in 0..self.frame.streams {
            self.send(stream_end(self.ns, self.link, slice_stream(slice, true, k)))?;
        }
        Ok(())
    }

    /// Inside a transaction, `DONE` on control; a statement that ends its transaction commits it here.
    async fn end_statement(self) -> Result<(), LinkError> {
        if !self.frame.ends_transaction {
            for frame in stream_data_frames(self.ns, self.link, CONTROL_STREAM, &stream_payload(CROSSING_DONE, &[])) {
                self.send(frame)?;
            }
            return Ok(());
        }
        let pending = std::mem::take(&mut *self.pending.lock().expect("pending lock poisoned"));
        if self.continues || self.wrote.load(Ordering::SeqCst) {
            commit(pending, &self.transactions).await?;
        } else {
            // Any upstream transaction open is another link's, which commits it.
            apply(pending).await?;
        }
        self.link_ended.store(true, Ordering::SeqCst);
        self.send(stream_end(self.ns, self.link, CONTROL_STREAM))?;
        self.send(link_end(self.ns, self.link, None))
    }
}

/// Rows far → near on a slice's first result stream, one frame per at most MAX_FRAME_ROWS rows,
/// each taking a credit.
struct RowSender<'a> {
    statement: &'a Statement,
    stream: i64,
    writer: Option<StreamWriter<Vec<u8>>>,
    sequence: i64,
}

impl<'a> RowSender<'a> {
    fn new(statement: &'a Statement, slice: i64) -> Self {
        Self {
            statement,
            stream: slice_stream(slice, false, 0),
            writer: None,
            sequence: 0,
        }
    }

    async fn send(&mut self, batch: &RecordBatch) -> Result<(), LinkError> {
        let statement = self.statement;
        for offset in (0..batch.num_rows()).step_by(MAX_FRAME_ROWS) {
            let rows = batch.slice(offset, MAX_FRAME_ROWS.min(batch.num_rows() - offset));
            let writer = match self.writer.as_mut() {
                Some(writer) => writer,
                None => self.writer.insert(
                    StreamWriter::try_new(Vec::new(), &rows.schema())
                        .map_err(|e| LinkError::invalid_input(e.to_string()))?,
                ),
            };
            writer.write(&rows).map_err(|e| LinkError::invalid_input(e.to_string()))?;
            let arrow = std::mem::take(writer.get_mut());
            let sequence = self.sequence;
            let header = format!("{sequence} {sequence} {sequence} {}", arrow.len());
            statement.credits[0]
                .acquire()
                .await
                .map_err(|_| LinkError::invalid_input("link ended"))?
                .forget();
            for frame in stream_data_frames(statement.ns, statement.link, self.stream, &stream_payload(&header, &arrow)) {
                statement.send(frame)?;
            }
            self.sequence += 1;
        }
        Ok(())
    }
}
