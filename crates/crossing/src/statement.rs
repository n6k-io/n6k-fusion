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
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::future::{try_join, try_join_all};
use futures::{FutureExt, StreamExt, TryStreamExt};
use tokio::sync::Semaphore;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::sync::oneshot;

use crate::error::{LinkError, log_panic};
use crate::event::{Ending, Facts, Outcome, PendingEvent};
use crate::idle::{Busy, ClientTransaction};
use crate::plan::{self, ClientPlan};
use crate::reader::{Name, Reader};
use crate::session::{Seam, Session, why_broken};
use crate::stream::{
    CONTROL_STREAM, CROSSING_DONE, Incoming, LinkOut, PlanFrame, Uncredited, frame_rows, link_end, slice_stream,
    split_payload, stream_credit, stream_data_frames, stream_end, stream_payload,
};
use n6k_fusion_core::database::Database;
use n6k_fusion_core::error::of_database;
use n6k_fusion_core::memory::{self, RowReservation};
use n6k_fusion_core::split;
use n6k_fusion_core::transaction::Transactions;
use n6k_fusion_core::write::{Action, Output, Plan, Rows, Source, Then, Write};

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
    transactions.ensure_not_rolled_back()?;
    match AssertUnwindSafe(transactions.commit()).catch_unwind().await {
        Ok(done) => Ok(done?),
        Err(panic) => {
            log_panic("a COMMIT", &*panic);
            Err(LinkError::invalid_input("n6k-fusion failed on this COMMIT: what was written may or may not be saved"))
        }
    }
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
    kept: RowReservation,
}

impl Arriving {
    fn decode(&mut self, payload: Vec<u8>, held: MemoryReservation) -> Result<(), LinkError> {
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
fn check_granted(write: &Write) -> Result<(), LinkError> {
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

/// One of a statement's slices: what runs here as a pipeline, its rows the client's.
struct Slice {
    id: i64,
    /// Those whose rows the client sends.
    seams: Vec<Arc<Seam>>,
    work: Work,
}

enum Work {
    Read(LogicalPlan),
    Write(Box<plan::Write>, Option<LogicalPlan>),
}

impl Slice {
    fn writes(&self) -> bool {
        matches!(self.work, Work::Write(..))
    }
}

pub struct Statement {
    pub ns: i64,
    pub link: i64,
    pub catalog: String,
    pub frame: PlanFrame,
    pub database: Arc<dyn Database>,
    /// The other databases open on the socket, which a plan may also name (`catalog_plans`).
    pub others: Vec<(String, Arc<dyn Database>)>,
    /// Those that are not there any more, and why.
    pub gone: Vec<(String, String)>,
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
    pub outbound: LinkOut,
}

/// What the host is told of a statement.
pub struct Logged {
    pub entry: PendingEvent,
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
        // A plan DataFusion panics on would otherwise leave the client waiting.
        let executed = AssertUnwindSafe(self.execute()).catch_unwind().await;
        let executed = executed.unwrap_or_else(|panic| {
            log_panic("a statement", &*panic);
            Err(LinkError::invalid_input("n6k-fusion failed on this plan"))
        });
        match &executed {
            Ok(()) => logged.end(Outcome::Ok, None),
            Err(error) => {
                let ending = Ending::rolled_back(Outcome::Error, Some(error.message.clone()));
                transaction.roll_back_unless_committing(ending);
                drop(logged);
            }
        }
        if let Err(error) = executed {
            outbound.end(link_end(ns, link, Some(&error)));
        }
    }

    fn send(&self, frame: Vec<u8>) -> Result<(), LinkError> {
        self.outbound.send(frame)
    }

    /// `written`: the name and the verb of each write.
    fn note(&self, written: Vec<(String, &'static str)>, read: &[Name]) {
        let mut verbs: Vec<&'static str> = written.iter().map(|(_, verb)| *verb).collect();
        verbs.dedup();
        let mut tables: Vec<String> = Vec::new();
        let read = read.iter().map(|(catalog, schema, table)| format!("{catalog}.{schema}.{table}"));
        for table in written.into_iter().map(|(table, _)| table).chain(read) {
            if !tables.contains(&table) {
                tables.push(table);
            }
        }
        let _ = self.facts.tables.set(tables);
        let _ = self.facts.verb.set(match verbs[..] {
            [] => "select",
            [verb] => verb,
            _ => "merge",
        });
    }

    /// Own database first.
    fn databases(&self) -> Vec<(String, Arc<dyn Database>)> {
        let mut all = vec![(self.catalog.clone(), Arc::clone(&self.database))];
        all.extend(self.others.iter().cloned());
        all
    }

    /// The database a write names, of those open on the socket.
    fn written(&self, write: &plan::Write) -> Result<(String, Arc<dyn Database>), LinkError> {
        let catalog = write.catalog.as_ref().unwrap_or(&self.catalog);
        if let Some((_, why)) = self.gone.iter().find(|(name, _)| name == catalog) {
            return Err(LinkError::invalid_input(why.clone()));
        }
        self.databases()
            .into_iter()
            .find(|(name, _)| name == catalog)
            .ok_or_else(|| LinkError::refused(format!("a write to the catalog {catalog:?}")))
    }

    /// The plan's slices, none of which has run.
    async fn slices(&self, plan: &mut ClientPlan, session: &Session) -> Result<Vec<Slice>, LinkError> {
        let written = plan.writes().map(|write| {
            let catalog = write.catalog.as_ref().unwrap_or(&self.catalog);
            (format!("{catalog}.{}.{}", write.schema, write.table), write.verb())
        });
        let written = written.collect();
        let sliced = std::mem::take(&mut plan.slices);
        let state = session.context.state();
        let reader = Reader::new(plan, &state, Some(session), &*self.database);
        let slices = async {
            let mut slices = Vec::new();
            for plan::Slice { id, work } in sliced {
                let (work, seams) = match work {
                    plan::Work::Read(read) => {
                        let (read, seams) = reader.relation(&read).await?;
                        (Work::Read(read), seams)
                    }
                    plan::Work::Write(write, None) => (Work::Write(write, None), Vec::new()),
                    plan::Work::Write(write, Some(source)) => {
                        let (source, seams) = reader.relation(&source).await?;
                        (Work::Write(write, Some(source)), seams)
                    }
                };
                slices.push(Slice { id, seams, work });
            }
            Ok::<_, LinkError>(slices)
        };
        let slices = slices.await;
        let read = reader.named();
        self.note(written, &read);
        for (catalog, _, _) in &read {
            self.transactions.may_read(catalog)?;
        }
        slices
    }

    async fn execute(mut self) -> Result<(), LinkError> {
        self.transactions.ensure_not_rolled_back()?;
        let read_plan = memory::reservation("plan");
        read_plan.try_grow(self.frame.plan.len().saturating_mul(PLAN_BYTES))?;
        let mut plan = ClientPlan::parse(&self.frame.plan)?;
        // One that is all of its client's transaction, and only reads, needs no part in it.
        let alone = self.frame.ends_transaction && self.transactions.is_empty() && plan.writes().next().is_none();
        let transactions = (!alone).then_some(&self.transactions);
        let session = Session::new(self.databases(), self.gone.clone(), transactions)?;
        let slices = self.slices(&mut plan, &session).await?;
        let (plan, session) = (&plan, &session);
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
        let (last, first): (Vec<_>, Vec<_>) = free.into_iter().partition(Slice::writes);
        let reads = try_join_all(first.into_iter().map(|slice| self.run_slice(slice, plan, session, (false, false))));
        let (done, read) = oneshot::channel();
        let reads = async {
            reads.await?;
            let _ = done.send(());
            Ok::<_, LinkError>(())
        };
        let rest = async {
            let _busy = self.transaction.begin_work()?;
            let mut read = Some(read);
            let mut written: Option<(Option<String>, String, String)> = None;
            let slices: Vec<Slice> = fed.into_iter().chain(last).collect();
            let mut writes = slices.iter().filter(|slice| slice.writes()).count();
            for slice in slices {
                // The client may send a slice's rows only once the one before has been answered.
                self.receive(&mut feed, &slice).await?;
                // A statement reads tables as they were before it.
                if let Some(read) = read.take() {
                    let _ = self.transaction.pause_work_for(read).await;
                }
                let (id, fed) = (slice.id, !slice.seams.is_empty());
                let mut part = (false, false);
                if let Work::Write(write, _) = &slice.work {
                    let table = write.named();
                    if written.as_ref().is_some_and(|before| *before != table) {
                        return Err(LinkError::not_implemented("n6k-fusion serves writes of one table per statement"));
                    }
                    writes -= 1;
                    part = (written.is_some(), writes > 0);
                    written = Some(table);
                }
                self.run_slice(slice, plan, session, part).await?;
                for k in 0..if fed { self.frame.streams } else { 0 } {
                    self.send(stream_end(self.ns, self.link, slice_stream(id, true, k)))?;
                }
            }
            Ok(())
        };
        self.transaction.pause_work_for(try_join(reads, rest)).await?;
        self.end_statement().await
    }

    /// Waits for the rows the client sends for a slice.
    async fn receive(&self, feed: &mut Feed, slice: &Slice) -> Result<(), LinkError> {
        let seam = match &slice.seams[..] {
            [] => return Ok(()),
            [seam] => seam,
            _ => return Err(LinkError::not_implemented("n6k-fusion serves one seam per slice")),
        };
        let streams: Vec<i64> = (0..self.frame.streams).map(|k| slice_stream(slice.id, true, k)).collect();
        while !streams.iter().all(|s| feed.ended.contains(s)) {
            match self.transaction.pause_work_for(feed.incoming.recv()).await {
                Some(Incoming::Data { stream, payload, held }) => {
                    feed.arrow.entry(stream).or_default().decode(payload, held)?;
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
        let schema = Arc::clone(seam.columns.arrow());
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
                let batch = crate::types::off_wire_batch(&batch).map_err(LinkError::invalid_input)?;
                batches.push(seam.columns.fit(&batch).map_err(|e| LinkError::invalid_input(e.to_string()))?);
            }
        }
        seam.fill(Rows { schema, batches, kept });
        Ok(())
    }

    /// `part`: whether a write goes on from one before it, and whether more come after it.
    async fn run_slice(
        &self,
        slice: Slice,
        plan: &ClientPlan,
        session: &Session,
        part: (bool, bool),
    ) -> Result<(), LinkError> {
        let Slice { id, seams, work } = slice;
        match work {
            Work::Read(read) => {
                let _busy = self.transaction.begin_work()?;
                let rows = session.context.execute_logical_plan(read).await?.execute_stream().await?;
                self.send_rows(id, rows, &self.facts.sent).await
            }
            Work::Write(write, source) => {
                let (catalog, database) = self.written(&write)?;
                if let Some(why) = why_broken(&catalog, &*database, &write.schema, &write.table) {
                    return Err(LinkError::invalid_input(why));
                }
                let table = database
                    .table(&write.schema, &write.table)
                    .ok_or_else(|| LinkError::invalid_input(format!("no table {}.{}", write.schema, write.table)))?;
                let source = match source {
                    None => None,
                    Some(source) => Some(match source_within(&catalog, &source, session)? {
                        Some(pushed_down) => pushed_down,
                        None => self.collect_source(source, &seams, session).await?,
                    }),
                };
                let columns = source.as_ref().map(|(_, schema)| schema);
                let state = session.context.state();
                let reader = Reader::new(plan, &state, None, &*self.database);
                let (action, condition) = write.action(&table, columns, &reader).await?;
                let grant = |verb| database.grant(&write.schema, &write.table, verb);
                let check = |verb| database.write_policy(&write.schema, &write.table, verb);
                let write = Write {
                    continues: part.0,
                    more: part.1,
                    action,
                    condition,
                    source: source.map(|(source, _)| source),
                    returning: write.returning(),
                    select: grant("select"),
                    update: grant("update"),
                    delete: grant("delete"),
                    insert_check: check("insert"),
                    update_check: check("update"),
                    schema: write.schema,
                    table: write.table,
                };
                self.write(id, write, &catalog, &*database).await
            }
        }
    }

    /// Hands a write to the database it is of. Its rows go with it: as a plan, where that database can read them all
    /// itself, and otherwise read here.
    async fn write(&self, slice: i64, write: Write, catalog: &str, database: &dyn Database) -> Result<(), LinkError> {
        check_granted(&write)?;
        if !write.continues {
            // Only now: the statement's own reads, on other links, have fed the rows.
            self.transactions.claim_write(catalog, database.commits())?;
        }
        let tables = [write.name()];
        let named = |error| of_database(catalog, &tables, error);
        let transaction = self.transactions.get_or_begin(catalog, database).await.map_err(named)?;
        self.wrote.store(true, Ordering::SeqCst);
        match database.execute(transaction, Plan::Write(Box::new(write))).await.map_err(named)? {
            Output::Count(count) => {
                self.facts.written.fetch_add(count as u64, Ordering::SeqCst);
                self.send_count(slice, count).await
            }
            Output::Rows(rows) => {
                let (schema, name) = (rows.schema(), catalog.to_owned());
                let rows = rows.map_err(move |error| of_database(&name, &tables, error));
                let rows = Box::pin(RecordBatchStreamAdapter::new(schema, rows));
                self.send_rows(slice, rows, &self.facts.written).await
            }
        }
    }

    async fn collect_source(
        &self,
        logical: LogicalPlan,
        seams: &[Arc<Seam>],
        session: &Session,
    ) -> Result<(Source, SchemaRef), LinkError> {
        let schema = Arc::new(logical.schema().as_arrow().clone());
        let mut kept: Vec<Arc<RowReservation>> =
            seams.iter().filter_map(|seam| seam.rows()).flat_map(|rows| rows.kept.clone()).collect();
        let mut read = RowReservation::beside(&kept);
        let mut rows = session.context.execute_logical_plan(logical).await?.execute_stream().await?;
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

    async fn send_count(&self, slice: i64, count: usize) -> Result<(), LinkError> {
        let count_schema = Arc::new(Schema::new(vec![Field::new("c0", DataType::Int64, true)]));
        let count_batch = RecordBatch::try_new(count_schema, vec![Arc::new(Int64Array::from(vec![count as i64]))])
            .map_err(|e| LinkError::invalid_input(e.to_string()))?;
        RowSender::new(self, slice).send(&count_batch).await?;
        self.send(stream_end(self.ns, self.link, slice_stream(slice, false, 0)))
    }

    async fn send_rows(
        &self,
        slice: i64,
        mut batches: SendableRecordBatchStream,
        count: &AtomicU64,
    ) -> Result<(), LinkError> {
        let mut rows = RowSender::new(self, slice);
        while let Some(batch) = batches.next().await {
            let batch = batch?;
            crate::types::check_sent(&batch).map_err(LinkError::invalid_input)?;
            let batch = crate::types::on_wire_batch(&batch).map_err(LinkError::invalid_input)?;
            let batch = positional(&batch)?;
            rows.send(&batch).await?;
            count.fetch_add(batch.num_rows() as u64, Ordering::SeqCst);
        }
        self.send(stream_end(self.ns, self.link, slice_stream(slice, false, 0)))
    }

    async fn end_statement(self) -> Result<(), LinkError> {
        if self.frame.ends_transaction {
            return self.commit_and_end_link().await;
        }
        let done = stream_payload(CROSSING_DONE, &[]);
        self.outbound.done(stream_data_frames(self.ns, self.link, CONTROL_STREAM, &done))
    }

    async fn commit_and_end_link(self) -> Result<(), LinkError> {
        self.outbound.enter_ending()?;
        // Otherwise any transaction open is another link's, which commits it.
        let commits = self.continues || self.wrote.load(Ordering::SeqCst);
        let committing = commits.then(|| self.transaction.begin_commit());
        if commits {
            commit(&self.transactions).await?;
        }
        if self.transactions.is_empty() {
            self.transaction.log.end(Ending::committed());
        }
        drop(committing);
        // The client may have closed the link meanwhile, which does not undo the commit.
        let _ = self.send(stream_end(self.ns, self.link, CONTROL_STREAM));
        self.outbound.end(link_end(self.ns, self.link, None));
        Ok(())
    }
}

/// `source` as a plan for the database of `catalog`, if that can read all of it itself.
fn source_within(
    catalog: &str,
    source: &LogicalPlan,
    session: &Session,
) -> Result<Option<(Source, SchemaRef)>, LinkError> {
    let optimised = session.context.state().optimize(source)?;
    let piece = split::piece(&optimised)?.filter(|(name, _)| name == catalog);
    Ok(piece.map(|(_, piece)| (Source::Plan(piece), Arc::new(source.schema().as_arrow().clone()))))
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
                .pause_work_for(credits.acquire())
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
            let held = statement.transaction.pause_work_for(statement.outbound.reserve_room(&frames)).await?;
            statement.outbound.send_rows(frames, &held)?;
            self.sequence += 1;
        }
        Ok(())
    }
}
