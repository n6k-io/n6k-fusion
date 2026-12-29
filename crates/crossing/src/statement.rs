use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use arrow::array::Int64Array;
use arrow::buffer::Buffer;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::reader::StreamDecoder;
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::RecordBatch;
use futures::future::{try_join, try_join_all};
use futures::{FutureExt, StreamExt};
use n6k_fusion_common::memory::{self, Reservation, RowReservation};
use n6k_fusion_common::types::{Column, Columns, of_substrait};
use n6k_fusion_common::wire::plan::{self, From, Slice, Work, Written as Writes};
use n6k_fusion_common::wire::types;
use n6k_fusion_core::{Core, Lent};
use n6k_fusion_protocol::provider::{Change, Error, Provider, Rows, Source, Write, Written};
use n6k_fusion_protocol::substrait::proto::{self, Plan};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::sync::{Semaphore, oneshot};

use crate::extension::Seam;
use crate::stream::{
    CONTROL_STREAM, CROSSING_DONE, Incoming, LinkOut, PlanFrame, Uncredited, frame_rows, link_end, slice_stream,
    split_payload, stream_credit, stream_data_frames, stream_end, stream_payload,
};
use n6k_fusion_serving::error::{LinkError, log_panic};
use n6k_fusion_serving::event::{Ending, Facts, Outcome};
use n6k_fusion_serving::idle::{Busy, ClientTransaction};
use n6k_fusion_serving::run::{Logged, commit};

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

/// The memory a plan takes once read, for each byte of its text: an empty list is two, and a value of 32 or more.
const PLAN_BYTES: usize = 32;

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
    pending: Vec<Reservation>,
    batches: Vec<(RecordBatch, RowReservation)>,
}

impl Arriving {
    fn decode(&mut self, payload: Vec<u8>, held: Reservation) -> Result<(), LinkError> {
        let header = payload.len() - split_payload(&payload)?.1.len();
        let mut arrow = Buffer::from_vec(payload);
        arrow.advance(header);
        self.pending.push(held);
        while let Some(batch) = self.decoder.decode(&mut arrow).map_err(|e| LinkError::invalid_input(e.to_string()))? {
            self.pending.clear();
            let kept = RowReservation::of([&batch])?;
            self.batches.push((batch, kept));
        }
        Ok(())
    }
}

/// Rows a slice reads as a relation among others.
struct Fed {
    seam: Seam<proto::Type>,
    lent: Lent,
}

struct Received {
    columns: Columns,
    batches: Vec<(RecordBatch, RowReservation)>,
}

fn columns_of(seam: &Seam<proto::Type>) -> Result<Columns, Error> {
    let column = |(i, of): (usize, &proto::Type)| Ok(Column::new(format!("c{i}"), of_substrait(of)?, true));
    Ok(Columns::new(seam.types.iter().enumerate().map(column).collect::<Result<_, Error>>()?))
}

/// Each batch is whoever takes it's to count from then on.
fn sent(received: Received) -> Rows {
    let batches = futures::stream::iter(received.batches.into_iter().map(|(batch, _kept)| Ok(batch)));
    Rows { schema: Arc::clone(received.columns.arrow()), batches: batches.boxed() }
}

pub struct Statement {
    pub ns: i64,
    pub link: i64,
    pub catalog: String,
    pub frame: PlanFrame,
    /// The databases a plan may name: with `catalog_plans`, all that are open on the socket.
    pub core: Core,
    /// Those that are not there any more, and why.
    pub gone: Vec<(String, String)>,
    /// One per slice, for its first result stream: the only one that carries rows.
    pub credits: Vec<Arc<Semaphore>>,
    pub incoming: UnboundedReceiver<Incoming>,
    pub uncredited: Uncredited,
    pub transaction: Arc<ClientTransaction>,
    pub _busy: Busy,
    pub facts: Arc<Facts>,
    /// The link has run another statement before this one.
    pub continues: bool,
    /// This statement has written.
    pub wrote: AtomicBool,
    pub outbound: LinkOut,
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
            Err(LinkError::bug("n6k-fusion failed on this plan"))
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

    /// The plan's slices, none of which has run, and the rows each is sent to read among others.
    fn slices(&self) -> Result<Vec<(Slice, Option<Fed>)>, LinkError> {
        let mut slices = plan::parse(&self.frame.plan)?;
        let tables = self.core.tables();
        let (mut read, mut writes) = (Vec::new(), Vec::new());
        let mut all = Vec::new();
        for slice in &mut slices {
            let mut lent = None;
            let seam = slice.take_seam(|seam| Ok(lent.insert(self.core.lend(columns_of(seam)?)).read()))?;
            let mut names = plan::in_full(&mut slice.work, &self.catalog, &tables)?;
            names.retain(|names| !lent.as_ref().is_some_and(|lent| lent.is(names)));
            read.extend(names);
            all.push(seam.zip(lent).map(|(seam, lent)| Fed { seam, lent }));
            if let Work::Write(written) = &slice.work {
                let write = &written.write;
                let catalog = write.catalog.clone().unwrap_or_default();
                writes.push((vec![catalog, write.schema.clone(), write.table.clone()], write.verb()));
            }
        }
        let mut named: Vec<String> = Vec::new();
        for names in writes.iter().map(|(names, _)| names).chain(&read) {
            let name = names.join(".");
            if !named.contains(&name) {
                named.push(name);
            }
        }
        let _ = self.facts.tables.set(named);
        let mut verbs: Vec<&'static str> = writes.iter().map(|(_, verb)| *verb).collect();
        verbs.dedup();
        let _ = self.facts.verb.set(match verbs[..] {
            [] => "select",
            [verb] => verb,
            _ => "merge",
        });
        let gone = |catalog: &String| self.gone.iter().find(|(name, _)| name == catalog);
        if let Some((_, why)) =
            writes.iter().map(|(names, _)| names).chain(&read).filter_map(|names| names.first()).find_map(gone)
        {
            return Err(LinkError::invalid_input(why.clone()));
        }
        Ok(slices.into_iter().zip(all).collect())
    }

    async fn execute(mut self) -> Result<(), LinkError> {
        self.transaction.open.ensure_not_rolled_back()?;
        let read_plan = memory::reservation();
        read_plan.try_grow(self.frame.plan.len().saturating_mul(PLAN_BYTES))?;
        let slices = self.slices()?;
        // One that is all of its client's transaction, and only reads, needs no part in it.
        let writes = slices.iter().any(|(slice, _)| matches!(slice.work, Work::Write(_)));
        let alone = self.frame.ends_transaction && self.transaction.open.is_empty() && !writes;
        let ids: Vec<i64> = slices.iter().map(|(slice, _)| slice.id).collect();
        if ids != self.frame.slices {
            return Err(LinkError::invalid_input("a plan's relations are not the slices it names"));
        }
        for id in ids {
            for k in 1..self.frame.streams {
                self.send(stream_end(self.ns, self.link, slice_stream(id, false, k)))?;
            }
        }
        let mut feed = Feed {
            incoming: std::mem::replace(&mut self.incoming, unbounded_channel().1),
            arrow: HashMap::new(),
            ended: HashSet::new(),
        };
        let (mut reads, mut reads_fed, mut writes, mut writes_fed) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for (Slice { id, work }, fed) in slices {
            match (work, fed) {
                (Work::Read(plan), None) => reads.push((id, *plan)),
                (Work::Read(plan), Some(fed)) => reads_fed.push((id, *plan, fed)),
                (Work::Write(written), fed) => {
                    writes.push((id, *written));
                    writes_fed.push(fed);
                }
            }
        }
        // What the client sends can depend on what it is sent: the reads run meanwhile.
        let reads = try_join_all(reads.into_iter().map(|(id, plan)| self.read(id, plan, alone)));
        let (done, read) = oneshot::channel();
        let reads = async {
            reads.await?;
            let _ = done.send(());
            Ok::<_, LinkError>(())
        };
        let writes = async {
            if writes.is_empty() && reads_fed.is_empty() {
                return Ok(());
            }
            let _busy = self.transaction.begin_work()?;
            for (id, plan, fed) in reads_fed {
                self.feed(&mut feed, id, &fed).await?;
                self.read(id, plan, alone).await?;
                self.end_fed(id)?;
            }
            if writes.is_empty() {
                return Ok(());
            }
            let table = |write: &Write| (write.catalog.clone(), write.schema.clone(), write.table.clone());
            let first = table(&writes[0].1.write);
            if writes.iter().any(|(_, written)| table(&written.write) != first) {
                return Err(LinkError::not_implemented("n6k-fusion serves writes of one table per statement"));
            }
            let (mut read, last) = (Some(read), writes.len() - 1);
            let writes = writes.into_iter().zip(writes_fed);
            for (i, ((id, Writes { write, declared, source }), beside)) in writes.enumerate() {
                // The client may send a slice's rows only once the one before has been answered.
                if let Some(beside) = &beside {
                    self.feed(&mut feed, id, beside).await?;
                }
                let (source, fed) = match source {
                    None => (None, false),
                    Some(From::Relation(relation)) => (Some(Source::Plan(relation)), beside.is_some()),
                    Some(From::Seam(seam)) => {
                        (Some(Source::Rows(sent(self.receive(&mut feed, id, &seam).await?))), true)
                    }
                };
                // A statement reads tables as they were before it.
                if let Some(read) = read.take() {
                    let _ = self.transaction.pause_work_for(read).await;
                }
                self.write(id, Change { write, declared, source, continues: i > 0, more: i < last }).await?;
                if fed {
                    self.end_fed(id)?;
                }
            }
            Ok(())
        };
        self.transaction.pause_work_for(try_join(reads, writes)).await?;
        self.end_statement().await
    }

    async fn feed(&self, feed: &mut Feed, slice: i64, fed: &Fed) -> Result<(), LinkError> {
        let Received { batches, .. } = self.receive(feed, slice, &fed.seam).await?;
        let (batches, kept) = batches.into_iter().unzip();
        fed.lent.fill(batches, kept);
        Ok(())
    }

    /// No more of what the client sent a slice is taken.
    fn end_fed(&self, slice: i64) -> Result<(), LinkError> {
        (0..self.frame.streams)
            .try_for_each(|k| self.send(stream_end(self.ns, self.link, slice_stream(slice, true, k))))
    }

    /// Waits for the rows the client sends for a slice.
    async fn receive(&self, feed: &mut Feed, slice: i64, seam: &Seam<proto::Type>) -> Result<Received, LinkError> {
        let columns = columns_of(seam)?;
        let streams: Vec<i64> = (0..self.frame.streams).map(|k| slice_stream(slice, true, k)).collect();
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
        let mut batches = Vec::new();
        for mut arrived in streams.iter().filter_map(|s| feed.arrow.remove(s)) {
            arrived.decoder.finish().map_err(|e| LinkError::invalid_input(e.to_string()))?;
            for (batch, kept) in arrived.batches {
                if batch.num_columns() != seam.types.len() {
                    let (sent, said) = (batch.num_columns(), seam.types.len());
                    return Err(LinkError::invalid_input(format!("{sent} columns arrived for {said}")));
                }
                let batch = types::off_wire_batch(&batch).map_err(LinkError::invalid_input)?;
                batches.push((columns.fit(&batch).map_err(|e| LinkError::invalid_input(e.to_string()))?, kept));
            }
        }
        Ok(Received { columns, batches })
    }

    async fn write(&self, slice: i64, change: Change) -> Result<(), LinkError> {
        self.wrote.store(true, Ordering::SeqCst);
        match self.transaction.open.write(&self.core, change).await? {
            Written::Rows(rows) => self.send_rows(slice, rows, &self.facts.written).await,
            Written::Count(count) => {
                self.facts.written.fetch_add(count, Ordering::SeqCst);
                let schema = Arc::new(Schema::new(vec![Field::new("c0", DataType::Int64, true)]));
                let count = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![count as i64]))]);
                let count = count.map_err(|e| LinkError::invalid_input(e.to_string()))?;
                RowSender::new(self, slice).send(&count).await?;
                self.send(stream_end(self.ns, self.link, slice_stream(slice, false, 0)))
            }
        }
    }

    async fn read(&self, id: i64, plan: Plan, alone: bool) -> Result<(), LinkError> {
        let _busy = self.transaction.begin_work()?;
        if !alone {
            let rows = self.transaction.open.read(&self.core, plan).await?;
            return self.send_rows(id, rows, &self.facts.sent).await;
        }
        let mut own = self.core.begin(true).await?;
        let rows = own.read(plan).await?;
        self.send_rows(id, rows, &self.facts.sent).await?;
        own.rollback().await;
        Ok(())
    }

    async fn send_rows(&self, slice: i64, mut read: Rows, count: &AtomicU64) -> Result<(), LinkError> {
        let mut rows = RowSender::new(self, slice);
        while let Some(batch) = read.batches.next().await {
            let batch = batch?;
            types::check_sent(&batch).map_err(LinkError::invalid_input)?;
            let batch = types::on_wire_batch(&batch).map_err(LinkError::invalid_input)?;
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
            commit(&self.transaction).await?;
        }
        if self.transaction.open.is_empty() {
            self.transaction.log.end(Ending::committed());
        }
        drop(committing);
        // The client may have closed the link meanwhile, which does not undo the commit.
        let _ = self.send(stream_end(self.ns, self.link, CONTROL_STREAM));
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
