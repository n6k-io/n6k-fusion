use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use datafusion::arrow::array::Int64Array;
use datafusion::arrow::buffer::Buffer;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::ipc::reader::StreamDecoder;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionContext;
use datafusion_substrait::logical_plan::consumer::from_substrait_plan;
use datafusion_substrait::substrait::proto;
use futures::future::{try_join, try_join_all};
use futures::{FutureExt, StreamExt};
use serde_json::Value as Json;
use tokio::sync::Semaphore;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::sync::oneshot;

use crate::error::LinkError;
use crate::event::{Ending, Entry, Facts, Outcome};
use crate::idle::{Busy, ClientTransaction};
use crate::plan::{
    Slice, WriteSpec, camel_cased, catalogs_read, expanded, named_row_ids, null_aware_in, readable, slices,
    tables_read, unwrap_slices, write_of, writes,
};
use crate::security::{Reachable, check_functions, check_logical, check_plan};
use crate::session::{SEAMS, session};
use crate::stream::{
    CONTROL_STREAM, CROSSING_DONE, Incoming, LinkOut, PlanFrame, Uncredited, frame_rows, link_end, slice_stream,
    split_payload, stream_credit, stream_data_frames, stream_end, stream_payload,
};
use n6k_fusion_core::database::Database;
use n6k_fusion_core::memory::{self, Kept};
use n6k_fusion_core::split;
use n6k_fusion_core::transaction::Transactions;
use n6k_fusion_core::view;
use n6k_fusion_core::write::{Action, Output, Plan, Rows, Source, Then, Write, fitted};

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

/// A transaction some link has rolled back cannot commit: what others did is gone.
pub async fn commit(transactions: &Transactions) -> Result<(), LinkError> {
    transactions.check()?;
    Ok(transactions.commit().await?)
}

/// What the client has sent on a statement's streams into here.
struct Feed {
    incoming: UnboundedReceiver<Incoming>,
    arrow: HashMap<i64, Arriving>,
    ended: HashSet<i64>,
}

/// The rows of one stream.
#[derive(Default)]
struct Arriving {
    decoder: StreamDecoder,
    /// Of frames that end within a batch.
    pending: Vec<MemoryReservation>,
    batches: Vec<RecordBatch>,
    kept: Kept,
}

impl Arriving {
    fn take(&mut self, payload: Vec<u8>, held: MemoryReservation) -> Result<(), LinkError> {
        let header = payload.len() - split_payload(&payload)?.1.len();
        let mut arrow = Buffer::from_vec(payload);
        arrow.advance(header);
        self.pending.push(held);
        while let Some(batch) = self.decoder.decode(&mut arrow).map_err(|e| LinkError::invalid_input(e.to_string()))? {
            self.pending.clear();
            self.kept.add(&batch)?;
            self.batches.push(batch);
        }
        Ok(())
    }
}

/// The memory a plan takes once read, for each byte of its text: an empty list is two, and a value of 32 or more.
const PLAN_BYTES: usize = 32;

/// The write is of what its grants allow; which rows is for the database to apply.
fn granted(write: &Write) -> Result<(), LinkError> {
    let refuse = |what: &str| Err(LinkError::permission(format!("{} does not take {what}", write.name())));
    let does =
        |test: fn(&Then) -> bool| matches!(&write.action, Action::Merge(whens) if whens.iter().any(|w| test(&w.then)));
    for (asks, grant, what) in [
        (
            matches!(write.action, Action::Insert(_)) || does(|t| matches!(t, Then::Insert(_))),
            &write.insert_check,
            "inserts",
        ),
        (matches!(write.action, Action::Update(_)) || does(|t| matches!(t, Then::Update(_))), &write.update, "updates"),
        (matches!(write.action, Action::Delete) || does(|t| matches!(t, Then::Delete)), &write.delete, "deletes"),
    ] {
        if asks && !grant.given() {
            return refuse(what);
        }
    }
    // All but an INSERT tell which rows their condition holds for.
    let reads = write.returning || !matches!(write.action, Action::Insert(_));
    if reads && !write.select.given() {
        return refuse("this without the select grant");
    }
    Ok(())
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
    pub uncredited: Uncredited,
    pub transactions: Arc<Transactions>,
    pub transaction: Arc<ClientTransaction>,
    pub _busy: Busy,
    pub facts: Arc<Facts>,
    /// The link has run another statement before this one.
    pub continues: bool,
    /// This statement has written.
    pub wrote: AtomicBool,
    /// Set just before this statement sends the link's `LINK_END`.
    pub link_ended: Arc<AtomicBool>,
    /// Set just before it sends `DONE`: the client may then send the link's next control frame.
    pub done: Arc<AtomicBool>,
    pub outbound: LinkOut,
}

/// What the host is told of a statement.
pub struct Logged {
    pub entry: Entry,
    pub facts: Arc<Facts>,
    pub transaction: Arc<ClientTransaction>,
}

impl Logged {
    fn end(&mut self, outcome: Outcome, error: Option<String>) {
        self.entry.note(|event| {
            event.verb = self.facts.verb.get().copied();
            event.tables = self.facts.tables.get().cloned().unwrap_or_default();
            event.rows = self.facts.rows();
        });
        self.entry.end(outcome, error);
    }
}

impl Drop for Logged {
    /// It was stopped, if it has not ended: by what ended its transaction, or by the client.
    fn drop(&mut self) {
        let ending = self.transaction.log.ending().filter(|ending| ending.outcome != Outcome::Ok).cloned();
        match ending {
            Some(ending) => self.end(ending.outcome, ending.error),
            None => self.end(Outcome::Cancelled, None),
        }
    }
}

impl Statement {
    pub async fn run(self, mut logged: Logged) {
        let (ns, link) = (self.ns, self.link);
        let transaction = Arc::clone(&self.transaction);
        let outbound = self.outbound.clone();
        let link_ended = Arc::clone(&self.link_ended);
        let transactions = Arc::clone(&self.transactions);
        // A plan DataFusion panics on would otherwise leave the client waiting.
        let executed = AssertUnwindSafe(self.execute()).catch_unwind().await;
        let executed = executed.unwrap_or_else(|_| Err(LinkError::invalid_input("n6k-fusion failed on this plan")));
        match &executed {
            Ok(()) => logged.end(Outcome::Ok, None),
            Err(error) => {
                transaction.log.end(Ending::rolled_back(Outcome::Error, Some(error.message.clone())));
                drop(logged);
            }
        }
        if let Err(error) = executed {
            transactions.roll_back();
            link_ended.store(true, Ordering::SeqCst);
            outbound.end(link_end(ns, link, Some(&error)));
        }
    }

    fn send(&self, frame: Vec<u8>) -> Result<(), LinkError> {
        self.outbound.send(frame)
    }

    fn note(&self, plan: &Json) {
        let written = writes(plan);
        let mut tables: Vec<String> = Vec::new();
        let named = |catalog: Option<&str>, schema: &str, table: &str| {
            format!("{}.{schema}.{table}", catalog.unwrap_or(&self.catalog))
        };
        let written_tables = written.iter().map(|w| named(w.catalog, w.schema, w.table));
        let read = tables_read(plan).into_iter().map(|(catalog, schema, table)| named(catalog, schema, table));
        for table in written_tables.chain(read) {
            if !tables.contains(&table) {
                tables.push(table);
            }
        }
        let mut verbs: Vec<&'static str> = written.iter().map(|w| w.verb).collect();
        verbs.dedup();
        let _ = self.facts.tables.set(tables);
        let _ = self.facts.verb.set(match verbs[..] {
            [] => "select",
            [verb] => verb,
            _ => "merge",
        });
    }

    /// `None` for a statement that is all of its client's transaction.
    fn transactions(&self) -> Option<&Arc<Transactions>> {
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
        let read_plan = memory::reservation("plan");
        read_plan.try_grow(self.frame.plan.len().saturating_mul(PLAN_BYTES))?;
        let json =
            serde_json::from_str(&self.frame.plan).map_err(|e| LinkError::invalid_input(format!("plan: {e}")))?;
        let mut json = camel_cased(json)?;
        readable(&mut json)?;
        check_plan(&json, &self.reachable())?;
        self.note(&json);
        for catalog in catalogs_read(&json, &self.catalog) {
            self.transactions.may_read(catalog)?;
        }
        named_row_ids(&mut json);
        expanded(&mut json)?;
        let slices = slices(&json)?;
        let ids: Vec<i64> = slices.iter().map(|s| s.id).collect();
        if ids != self.frame.slices {
            return Err(LinkError::invalid_input("a plan's relations are not the slices it names"));
        }
        for id in ids {
            for k in 1..self.frame.streams {
                self.send(stream_end(self.ns, self.link, slice_stream(id, false, k)))?;
            }
        }
        // What the client sends can depend on what it is sent: those that need none of it run meanwhile.
        let (fed, free): (Vec<_>, Vec<_>) = slices.into_iter().partition(|s| !s.seams.is_empty());
        let mut feed = Feed {
            incoming: std::mem::replace(&mut self.incoming, unbounded_channel().1),
            arrow: HashMap::new(),
            ended: HashSet::new(),
        };
        let mut first = Vec::new();
        let mut last = Vec::new();
        for slice in free {
            if write_of(&slice.plan)?.is_some() { last.push(slice) } else { first.push(slice) }
        }
        let none = HashMap::new();
        let reads = try_join_all(first.into_iter().map(|slice| self.read(slice.id, slice.plan, &none)));
        let (done, read) = oneshot::channel();
        let reads = async {
            reads.await?;
            let _ = done.send(());
            Ok::<_, LinkError>(())
        };
        let rest = async {
            let _busy = self.transaction.work()?;
            let mut read = Some(read);
            let mut written: Option<WriteSpec> = None;
            let slices: Vec<Slice> = fed.into_iter().chain(last).collect();
            let mut writes =
                slices.iter().map(|s| write_of(&s.plan).map(|w| usize::from(w.is_some()))).sum::<Result<usize, _>>()?;
            for slice in slices {
                // The client may send a slice's rows only once the one before has been answered.
                let rows = self.receive(&mut feed, &slice).await?;
                // A statement reads tables as they were before it.
                if let Some(read) = read.take() {
                    let _ = self.transaction.waiting(read).await;
                }
                match write_of(&slice.plan)? {
                    Some(write) => {
                        if written.as_ref().is_some_and(|w| !w.same_table(&write)) {
                            return Err(LinkError::not_implemented(
                                "n6k-fusion serves writes of one table per statement",
                            ));
                        }
                        writes -= 1;
                        self.write(&slice, &write, (written.is_some(), writes > 0), rows).await?;
                        written = Some(write);
                    }
                    None => self.read(slice.id, slice.plan.clone(), &rows).await?,
                }
                for k in 0..if slice.seams.is_empty() { 0 } else { self.frame.streams } {
                    self.send(stream_end(self.ns, self.link, slice_stream(slice.id, true, k)))?;
                }
            }
            Ok(())
        };
        self.transaction.waiting(try_join(reads, rest)).await?;
        self.end_statement().await
    }

    /// The rows the client sends for a slice, by seam.
    async fn receive(&self, feed: &mut Feed, slice: &Slice) -> Result<HashMap<i64, Rows>, LinkError> {
        let (seam, schema) = match &slice.seams[..] {
            [] => return Ok(HashMap::new()),
            [seam] => seam,
            _ => return Err(LinkError::not_implemented("n6k-fusion serves one seam per slice")),
        };
        let streams: Vec<i64> = (0..self.frame.streams).map(|k| slice_stream(slice.id, true, k)).collect();
        while !streams.iter().all(|s| feed.ended.contains(s)) {
            match self.transaction.waiting(feed.incoming.recv()).await {
                Some(Incoming::Data { stream, payload, held }) => {
                    feed.arrow.entry(stream).or_default().take(payload, held)?;
                    if let Some(frames) = self.uncredited.lock().expect("uncredited lock poisoned").get_mut(&stream) {
                        *frames -= 1;
                    }
                    self.send(stream_credit(self.ns, self.link, stream, 1))?;
                }
                Some(Incoming::End { stream }) => drop(feed.ended.insert(stream)),
                None => return Err(LinkError::invalid_input("link closed before its rows ended")),
            }
        }
        let invalid = |e: datafusion::arrow::error::ArrowError| LinkError::invalid_input(e.to_string());
        let nullable = schema.fields().iter().map(|f| f.as_ref().clone().with_nullable(true));
        let schema = Arc::new(Schema::new(nullable.collect::<Vec<_>>()));
        let mut batches = Vec::new();
        let mut kept = Vec::new();
        for mut arrived in streams.iter().filter_map(|s| feed.arrow.remove(s)) {
            arrived.decoder.finish().map_err(invalid)?;
            kept.push(Arc::new(arrived.kept));
            for batch in arrived.batches {
                if batch.num_columns() != schema.fields().len() {
                    let (sent, said) = (batch.num_columns(), schema.fields().len());
                    return Err(LinkError::invalid_input(format!("{sent} columns arrived for {said}")));
                }
                let columns = batch.columns().iter().zip(schema.fields()).map(|(values, field)| fitted(values, field));
                let columns = columns.collect::<Result<Vec<_>, _>>()?;
                batches.push(RecordBatch::try_new(Arc::clone(&schema), columns).map_err(invalid)?);
            }
        }
        Ok(HashMap::from([(*seam, Rows { schema, batches, kept })]))
    }

    /// Hands a write to the database it names. Its rows go with it: as a plan, where that database can read them all
    /// itself, and otherwise read here.
    async fn write(
        &self,
        slice: &Slice,
        spec: &WriteSpec,
        (continues, more): (bool, bool),
        seams: HashMap<i64, Rows>,
    ) -> Result<(), LinkError> {
        let (catalog, database) = self.written(spec)?;
        let table = database
            .table(&spec.schema, &spec.table)
            .ok_or_else(|| LinkError::invalid_input(format!("no table {}.{}", spec.schema, spec.table)))?;
        let source = match &spec.source {
            None => None,
            Some(source) => Some(self.source(source.clone(), &catalog, seams).await?),
        };
        let columns = source.as_ref().map(|(_, schema)| schema);
        let (action, condition) = spec.action(&slice.plan, &table.readable(), columns, &*self.database).await?;
        let grant = |verb| database.grant(&spec.schema, &spec.table, verb);
        let write = Write {
            schema: spec.schema.clone(),
            table: spec.table.clone(),
            continues,
            more,
            action,
            condition,
            source: source.map(|(source, _)| source),
            returning: spec.returning(),
            select: grant("select"),
            update: grant("update"),
            delete: grant("delete"),
            insert_check: database.check(&spec.schema, &spec.table, "insert"),
            update_check: database.check(&spec.schema, &spec.table, "update"),
        };
        granted(&write)?;
        if !continues {
            // Only now: the statement's own reads, on other links, have fed the rows.
            self.transactions.may_write(&catalog, database.commits())?;
        }
        let transaction = self.transactions.of(&catalog, &*database).await?;
        self.wrote.store(true, Ordering::SeqCst);
        match database.execute(transaction, Plan::Write(Box::new(write))).await? {
            Output::Count(count) => {
                self.facts.written.fetch_add(count as u64, Ordering::SeqCst);
                self.send_count(slice.id, count).await
            }
            Output::Rows(rows) => self.send_rows(slice.id, rows, &self.facts.written).await,
        }
    }

    async fn source(
        &self,
        json: Json,
        target: &str,
        seams: HashMap<i64, Rows>,
    ) -> Result<(Source, SchemaRef), LinkError> {
        let ctx = session(&self.databases(), Some(&self.transactions), &seams)?;
        let logical = self.logical(&ctx, json, &seams).await?;
        let optimised = ctx.state().optimize(&logical)?;
        let schema = Arc::new(logical.schema().as_arrow().clone());
        if let Some((name, piece)) = split::piece(&optimised)?
            && name == target
        {
            return Ok((Source::Plan(piece), schema));
        }
        let mut kept: Vec<Arc<Kept>> = seams.into_values().flat_map(|rows| rows.kept).collect();
        let mut read = Kept::beside(&kept);
        let mut rows = ctx.execute_logical_plan(logical).await?.execute_stream().await?;
        let mut batches = Vec::new();
        while let Some(batch) = rows.next().await {
            let batch = batch?;
            read.add(&batch)?;
            batches.push(batch);
        }
        kept.push(Arc::new(read));
        let schema = batches.first().map_or(schema, RecordBatch::schema);
        Ok((Source::Rows(Rows { schema: Arc::clone(&schema), batches, kept }), schema))
    }

    async fn logical(
        &self,
        ctx: &SessionContext,
        json: Json,
        seams: &HashMap<i64, Rows>,
    ) -> Result<LogicalPlan, LinkError> {
        let mut reachable = self.reachable();
        let (catalog, schema) = SEAMS;
        reachable.tables.extend(seams.keys().map(|s| (catalog.to_owned(), schema.to_owned(), s.to_string())));
        let plan: proto::Plan =
            serde_json::from_value(unwrap_slices(json)?).map_err(|e| LinkError::invalid_input(format!("plan: {e}")))?;
        let logical = from_substrait_plan(&ctx.state(), &plan).await?;
        check_logical(&logical, &reachable)?;
        check_functions(&logical, &*self.database)?;
        Ok(view::expanded(null_aware_in(logical)?)?)
    }

    async fn send_count(&self, slice: i64, count: usize) -> Result<(), LinkError> {
        let count_schema = Arc::new(Schema::new(vec![Field::new("c0", DataType::Int64, true)]));
        let count_batch = RecordBatch::try_new(count_schema, vec![Arc::new(Int64Array::from(vec![count as i64]))])
            .map_err(|e| LinkError::invalid_input(e.to_string()))?;
        RowSender::new(self, slice).send(&count_batch).await?;
        self.send(stream_end(self.ns, self.link, slice_stream(slice, false, 0)))
    }

    async fn read(&self, slice: i64, json: Json, seams: &HashMap<i64, Rows>) -> Result<(), LinkError> {
        let _busy = self.transaction.work()?;
        let ctx = session(&self.databases(), self.transactions(), seams)?;
        let logical = self.logical(&ctx, json, seams).await?;
        self.send_rows(slice, ctx.execute_logical_plan(logical).await?.execute_stream().await?, &self.facts.sent).await
    }

    async fn send_rows(
        &self,
        slice: i64,
        mut batches: SendableRecordBatchStream,
        count: &AtomicU64,
    ) -> Result<(), LinkError> {
        let mut rows = RowSender::new(self, slice);
        while let Some(batch) = batches.next().await {
            let batch = positional(&batch?)?;
            rows.send(&batch).await?;
            count.fetch_add(batch.num_rows() as u64, Ordering::SeqCst);
        }
        self.send(stream_end(self.ns, self.link, slice_stream(slice, false, 0)))
    }

    /// Inside a transaction, `DONE` on control; a statement that ends its transaction commits it here.
    async fn end_statement(self) -> Result<(), LinkError> {
        if !self.frame.ends_transaction {
            self.done.store(true, Ordering::SeqCst);
            for frame in stream_data_frames(self.ns, self.link, CONTROL_STREAM, &stream_payload(CROSSING_DONE, &[])) {
                self.send(frame)?;
            }
            return Ok(());
        }
        // Otherwise any transaction open is another link's, which commits it.
        if self.continues || self.wrote.load(Ordering::SeqCst) {
            commit(&self.transactions).await?;
        }
        if self.transactions.is_empty() {
            self.transaction.log.end(Ending::committed());
        }
        self.link_ended.store(true, Ordering::SeqCst);
        self.send(stream_end(self.ns, self.link, CONTROL_STREAM))?;
        self.outbound.end(link_end(self.ns, self.link, None));
        Ok(())
    }
}

/// Rows far → near on a slice's first result stream, in frames of `frame_rows`, each taking a credit.
struct RowSender<'a> {
    statement: &'a Statement,
    stream: i64,
    /// The slice's among the statement's.
    place: usize,
    writer: Option<StreamWriter<Vec<u8>>>,
    sequence: i64,
}

impl<'a> RowSender<'a> {
    fn new(statement: &'a Statement, slice: i64) -> Self {
        Self {
            statement,
            stream: slice_stream(slice, false, 0),
            place: statement.frame.slices.iter().position(|s| *s == slice).expect("one of the statement's"),
            writer: None,
            sequence: 0,
        }
    }

    async fn send(&mut self, batch: &RecordBatch) -> Result<(), LinkError> {
        let statement = self.statement;
        let most = frame_rows(batch);
        for offset in (0..batch.num_rows()).step_by(most) {
            let credits = statement.credits.get(self.place);
            let credits = credits.ok_or_else(|| LinkError::invalid_input("a plan has no stream for its rows"))?;
            statement
                .transaction
                .waiting(credits.acquire())
                .await
                .map_err(|_| LinkError::invalid_input("link ended"))?
                .forget();
            let rows = batch.slice(offset, most.min(batch.num_rows() - offset));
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
            let payload = stream_payload(&header, &arrow);
            let frames = stream_data_frames(statement.ns, statement.link, self.stream, &payload);
            let held = statement.transaction.waiting(statement.outbound.room(&frames)).await?;
            statement.outbound.send_rows(frames, &held)?;
            self.sequence += 1;
        }
        Ok(())
    }
}
