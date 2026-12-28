//! `QUERY` and `EXEC`: one statement of SQL from the client, in a transaction of its own.

use std::panic::AssertUnwindSafe;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use futures::{FutureExt, StreamExt, stream};
use n6k_fusion_common::context::{self, Scope};
use n6k_fusion_common::memory;
use n6k_fusion_common::wire::types;
use n6k_fusion_core::{Core, Lent};
use n6k_fusion_protocol::provider::{Change, Provider, Rows, Transaction, Written};
use n6k_fusion_protocol::substrait::proto::{Plan, plan_rel};

use crate::error::{LinkError, log_panic};
use crate::event::{Ending, Facts, Kind, Outcome, PendingEvent, TransactionLog};
use crate::rpc::{Answering, RpcError};
use crate::served::Served;

/// The memory a statement takes once read, for each byte of its text.
const SQL_BYTES: usize = 32;

pub enum Planned {
    /// Of these rows too, if any: they are to live until it is read.
    Read(Box<Plan>, Vec<Lent>),
    Write(Box<Change>),
}

/// Reads SQL.
#[async_trait]
pub trait Sql: Send + Sync {
    /// The one statement `sql` is, over the tables of `core`, and those it names, as `catalog.schema.name`. `gone` are the catalogs
    /// that cannot be used, and why, and `default` is that of a name without one, if there is one.
    async fn plan(
        &self,
        sql: &str,
        core: &Core,
        gone: &[(String, String)],
        default: Option<&str>,
    ) -> Result<(Planned, Vec<String>), LinkError>;
}

/// What a plan's columns are called.
pub fn names_of(plan: &Plan) -> Vec<String> {
    match plan.relations.first().and_then(|of| of.rel_type.as_ref()) {
        Some(plan_rel::RelType::Root(root)) => root.names.clone(),
        _ => Vec::new(),
    }
}

/// `schema`, its columns called `names` where there are as many.
pub fn called(schema: &SchemaRef, names: &[String]) -> SchemaRef {
    if names.len() != schema.fields().len() {
        return Arc::clone(schema);
    }
    let fields = schema.fields().iter().zip(names).map(|(field, name)| field.as_ref().clone().with_name(name));
    Arc::new(Schema::new_with_metadata(fields.collect::<Vec<_>>(), schema.metadata().clone()))
}

/// Whichever is first holds: a statement that commits is not cancelled any more.
#[derive(Debug)]
pub enum Decided {
    Cancelled,
    Commits,
}

pub struct Asked {
    pub sql: String,
    /// The database of the session it was asked on, if that has one.
    pub catalog: Option<String>,
    /// Of `QUERY`, rather than `EXEC`.
    pub gives_rows: bool,
    pub served: Arc<Served>,
    pub scope: Scope,
    pub planner: Arc<dyn Sql>,
    pub answering: Answering,
    pub decided: Arc<OnceLock<Decided>>,
}

/// What the host is told.
struct Told {
    entry: PendingEvent,
    facts: Facts,
    log: TransactionLog,
}

impl Told {
    fn end(&mut self, ending: Ending) {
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
        let mut told = Told { entry, facts: Facts::default(), log: TransactionLog::default() };
        told.log.start(&self.served.events, &self.scope.context);
        let done = AssertUnwindSafe(self.answer(&mut told)).catch_unwind().await.unwrap_or_else(|panic| {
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
                told.end(Ending::rolled_back(Outcome::Error, Some(error.message.clone())));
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
        let (planned, named) = self.planner.plan(&self.sql, &core, &gone, self.catalog.as_deref()).await?;
        let _ = told.facts.tables.set(named);
        match planned {
            Planned::Read(..) if !self.gives_rows => Err(wrong("EXEC is for a statement that writes: use QUERY")),
            Planned::Read(plan, _lent) => {
                let _ = told.facts.verb.set("select");
                let mut transaction = core.begin(true).await?;
                let sent = self.send_read(&mut *transaction, *plan, &told.facts).await;
                transaction.rollback().await;
                sent.map(|()| None)
            }
            Planned::Write(change) => {
                let _ = told.facts.verb.set(change.write.verb());
                let mut transaction = core.begin(false).await?;
                let written = match transaction.write(*change).await {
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
                self.answering.fail(&error.into());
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
    fn from(LinkError { exception_type, message, .. }: LinkError) -> Self {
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
        Self { exception_type, message }
    }
}
