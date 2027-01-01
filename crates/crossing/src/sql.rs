//! `QUERY` and `EXEC`: one statement of SQL from the client, in a transaction of its own.

use std::panic::AssertUnwindSafe;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use futures::{FutureExt, StreamExt, stream};
use n6k_fusion_common::context::{self, Scope};
use n6k_fusion_common::memory;
use n6k_fusion_common::wire::plan::Work;
use n6k_fusion_common::wire::types;
use n6k_fusion_core::Core;
use n6k_fusion_protocol::provider::{Provider, Rows, Transaction, Written};
use n6k_fusion_protocol::substrait::proto::Plan;

use crate::rpc::{Answering, RpcError};
use n6k_fusion_serving::error::{LinkError, log_panic};
use n6k_fusion_serving::event::{Ending, Facts, Kind, Outcome, PendingEvent, TransactionLog};
use n6k_fusion_serving::places::{Places, Wants, query_time};
use n6k_fusion_serving::served::Served;
use n6k_fusion_serving::sql::{Planned, Sql, SqlDialect, called, names_of};
use n6k_fusion_serving::work::{change, prepare};

/// The memory a statement takes once read, for each byte of its text.
const SQL_BYTES: usize = 32;

/// Whichever is first holds: a statement that commits is not cancelled any more.
#[derive(Debug)]
pub enum Decided {
    Cancelled,
    Commits,
}

pub struct Asked {
    pub sql: String,
    pub dialect: SqlDialect,
    /// The database of the session it was asked on, if that has one.
    pub catalog: Option<String>,
    /// Of `QUERY`, rather than `EXEC`.
    pub gives_rows: bool,
    pub served: Arc<Served>,
    pub scope: Scope,
    pub wants: Wants,
    pub planner: Arc<dyn Sql>,
    pub answering: Answering,
    pub decided: Arc<OnceLock<Decided>>,
}

/// What the host is told.
struct Told {
    entry: PendingEvent,
    facts: Facts,
    log: TransactionLog,
    places: Places,
}

impl Told {
    /// Before its client is told: it may ask for the next at once.
    fn end(&mut self, ending: Ending) {
        self.places = Places::default();
        let (outcome, error) = (ending.outcome, ending.error.clone());
        self.log.end(ending);
        self.note();
        self.entry.end(outcome, error);
    }

    fn note(&mut self) {
        let facts = &self.facts;
        self.entry.note(|event| {
            event.verb = facts.verb.get().copied();
            event.tables = facts.tables.get().cloned().unwrap_or_default();
            event.rows = facts.rows();
        });
    }
}

impl Drop for Told {
    /// It was stopped, if it has not ended.
    fn drop(&mut self) {
        self.note();
    }
}

fn wrong(message: impl Into<String>) -> LinkError {
    LinkError::invalid_input(message)
}

impl Asked {
    pub async fn run(self) {
        let mut entry = self.served.events.start(Kind::Statement, &self.scope.context);
        entry.note(|event| event.catalog = self.catalog.clone());
        let mut told =
            Told { entry, facts: Facts::default(), log: TransactionLog::default(), places: Places::default() };
        told.log.start(&self.served.events, &self.scope.context);
        let clock = context::clock();
        let done = async { clock.run(self.answer(&mut told)).await? };
        let done = AssertUnwindSafe(done).catch_unwind().await.unwrap_or_else(|panic| {
            log_panic("a statement", &*panic);
            Err(LinkError::bug("n6k-fusion failed on this statement"))
        });
        match done {
            Ok(None) => {
                told.end(Ending::committed());
                let _ = self.answering.end(Vec::new());
            }
            Ok(Some(written)) => self.commit(told, written).await,
            Err(error) => {
                let outcome = if error.is_idle { Outcome::Idle } else { Outcome::Error };
                told.end(Ending::rolled_back(outcome, Some(error.message.clone())));
                self.answering.fail(&error.into());
            }
        }
    }

    /// What it wrote, if it is a write, which is to be committed. The rows of a read have been sent.
    async fn answer(&self, told: &mut Told) -> Result<Option<(Box<dyn Transaction>, u64)>, LinkError> {
        let read = memory::reservation();
        read.try_grow(self.sql.len().saturating_mul(SQL_BYTES))?;
        let (open, gone) = self.served.bound(&self.scope.context);
        let core = Core::new(open);
        let Planned { mut work, lent } =
            self.planner.plan(&self.sql, self.dialect, &core, &gone, self.catalog.as_deref()).await?;
        let lent: Vec<_> = lent.iter().collect();
        let limits = prepare([&mut work], &lent, &core, self.catalog.as_deref(), &gone, &told.facts)?;
        if matches!(work, Work::Read(_)) && !self.gives_rows {
            return Err(wrong("EXEC is for a statement that writes: use QUERY"));
        }
        let clock = context::clock();
        query_time(&limits).inspect(|most| clock.limit_to(*most));
        told.places = clock.pause_for(self.wants.on(&limits).places()).await?;
        match work {
            Work::Read(plan) => {
                let mut transaction = core.begin(true).await?;
                let sent = self.send_read(&mut *transaction, *plan, &told.facts).await;
                transaction.rollback().await;
                sent.map(|()| None)
            }
            Work::Write(written) => {
                let change = change(*written, None, false, false)?;
                let mut transaction = core.begin(false).await?;
                let written = match transaction.write(change).await {
                    Ok(Written::Count(count)) => Ok(count),
                    Ok(Written::Rows(_)) => Err(wrong("a write gave rows it was not asked for")),
                    Err(error) => Err(error.into()),
                };
                match written {
                    Ok(count) => {
                        told.facts.written.fetch_add(count, Ordering::SeqCst);
                        Ok(Some((transaction, count)))
                    }
                    Err(error) => {
                        transaction.rollback().await;
                        Err(error)
                    }
                }
            }
        }
    }

    async fn send_read(&self, transaction: &mut dyn Transaction, plan: Plan, facts: &Facts) -> Result<(), LinkError> {
        let names = names_of(&plan);
        let Rows { schema, batches } = transaction.read(plan).await?;
        let schema = called(&schema, &names);
        let on_wire = |batch: RecordBatch| {
            types::check_sent(&batch)?;
            types::on_wire_batch(&batch)
        };
        let sent = on_wire(RecordBatch::new_empty(Arc::clone(&schema))).map_err(wrong)?.schema();
        let batches = batches.map(|batch| {
            let batch = RecordBatch::try_new(Arc::clone(&schema), batch?.columns().to_vec());
            on_wire(batch.map_err(|e| wrong(e.to_string()))?).map_err(wrong)
        });
        let note = |rows| {
            facts.sent.fetch_add(rows, Ordering::SeqCst);
        };
        self.answering.rows(&sent, batches, note).await
    }

    /// Once begun it ends, if the client cancels or leaves too.
    async fn commit(self, mut told: Told, (transaction, count): (Box<dyn Transaction>, u64)) {
        if self.decided.set(Decided::Commits).is_err() {
            transaction.rollback().await;
            return;
        }
        let scope = self.scope.clone();
        let committing = async move {
            let done = match AssertUnwindSafe(transaction.commit()).catch_unwind().await {
                Ok(done) => done.map_err(LinkError::from),
                Err(panic) => {
                    log_panic("a COMMIT", &*panic);
                    Err(LinkError::bug("n6k-fusion failed on this COMMIT: what was written may or may not be saved"))
                }
            };
            if let Err(error) = done {
                let message = Some(error.message.clone());
                told.end(Ending { verb: "commit", outcome: Outcome::Error, error: message });
                return self.answering.fail(&error.into());
            }
            told.end(Ending::committed());
            if let Err(error) = self.answer_written(count).await {
                let message = format!("what it wrote is saved, but not all of its answer was sent: {}", error.message);
                self.answering.fail(&LinkError { message, ..error }.into());
            }
        };
        let _ = tokio::spawn(context::scope(scope, committing)).await;
    }

    async fn answer_written(&self, count: u64) -> Result<(), LinkError> {
        if !self.gives_rows {
            return self.answering.end(vec![("rowcount", count.into())]);
        }
        let schema = Arc::new(Schema::new(vec![Field::new("Count", DataType::Int64, true)]));
        let count = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![count as i64]))]);
        let count = count.map_err(|e| wrong(e.to_string()));
        self.answering.rows(&schema, stream::iter([count]), |_| ()).await?;
        self.answering.end(Vec::new())
    }
}

impl From<LinkError> for RpcError {
    /// By the name of the exception's class, as a request's errors go.
    fn from(LinkError { exception_type, message, is_idle, .. }: LinkError) -> Self {
        let exception_type = match exception_type {
            "Permission" => "PermissionException",
            "Not implemented" => "NotImplementedException",
            "Constraint" => "ConstraintException",
            "TransactionContext" => "TransactionException",
            "Conversion" => "ConversionException",
            "Out of Range" => "OutOfRangeException",
            "Out of Memory" => "OutOfMemoryException",
            "INTERRUPT" => "InterruptException",
            "IO" | "Executor" => "IOException",
            _ => "InvalidInputException",
        };
        Self { exception_type, message, is_idle }
    }
}
