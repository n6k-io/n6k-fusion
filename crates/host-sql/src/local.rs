//! SQL from the host, in this process, run as a client with its context would run it: one transaction at a time, until
//! `commit` or `rollback`.

use std::any::Any;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast;
use futures::{FutureExt, TryStreamExt};
use log::warn;
use n6k_fusion_common::context::{self, Context, Scope};
use n6k_fusion_common::memory::{ClientMemory, RowReservation};
use n6k_fusion_core::Core;
use n6k_fusion_protocol::provider::Written;
use n6k_fusion_serving::error::{LinkError, log_panic};
use n6k_fusion_serving::event::{Ending, Facts, Kind, Outcome};
use n6k_fusion_serving::idle::{ClientTransaction, IdleWatcher};
use n6k_fusion_serving::run::{Logged, commit};
use n6k_fusion_serving::served::Served;
use n6k_fusion_serving::sql::{Planned, SqlDialect, called, names_of};
use tokio::runtime::Handle;
use tokio::sync::Mutex;

use crate::plan;

/// The rows of a read, all held, and counted against the client's memory for as long.
pub struct Rows {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
    _kept: RowReservation,
}

impl Rows {
    pub fn count(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }
}

struct Current {
    transaction: Arc<ClientTransaction>,
    /// The idle watcher has it.
    watched: bool,
}

impl Current {
    fn fresh(runtime: &Handle) -> Self {
        Self { transaction: Arc::new(ClientTransaction::new(runtime.clone())), watched: false }
    }
}

pub struct Local {
    served: Arc<Served>,
    context: Context,
    kept: Option<Arc<dyn Any + Send + Sync>>,
    memory: Arc<ClientMemory>,
    watcher: IdleWatcher,
    core: Core,
    runtime: Handle,
    /// Held while a statement runs: one at a time.
    current: Mutex<Current>,
}

impl Drop for Local {
    fn drop(&mut self) {
        let transaction = &self.current.get_mut().transaction;
        transaction.roll_back_unless_committing(Ending::rolled_back(Outcome::Cancelled, None));
    }
}

impl Local {
    pub fn new(served: Arc<Served>, context: Context, runtime: Handle) -> Self {
        let memory = Arc::new(ClientMemory::new(Arc::clone(&served.memory)));
        let watcher = IdleWatcher::new(served.idle_timeout, &runtime);
        let current = Mutex::new(Current::fresh(&runtime));
        Self { served, context, kept: None, memory, watcher, core: Core::default(), runtime, current }
    }

    /// `kept` is there for the callbacks its statements run.
    pub fn with_kept(mut self, kept: Arc<dyn Any + Send + Sync>) -> Self {
        self.kept = Some(kept);
        self
    }

    fn scope(&self) -> Scope {
        Scope { context: Arc::clone(&self.context), memory: Arc::clone(&self.memory) as _, kept: self.kept.clone() }
    }

    fn fresh(&self) -> Current {
        Current::fresh(&self.runtime)
    }

    /// The rows of a statement that writes nothing.
    pub async fn query(&self, sql: &str, dialect: SqlDialect) -> Result<Rows, LinkError> {
        match self.statement(one(sql, dialect)?, Some(false), dialect).await? {
            Ran::Rows(rows) => Ok(rows),
            _ => unreachable!("a read gives rows"),
        }
    }

    /// How many rows a statement that writes wrote.
    pub async fn execute(&self, sql: &str, dialect: SqlDialect) -> Result<u64, LinkError> {
        match self.statement(one(sql, dialect)?, Some(true), dialect).await? {
            Ran::Written { count, .. } => Ok(count),
            _ => unreachable!("a write gives a count"),
        }
    }

    /// Each statement of `sql` in turn, as Postgres runs a simple query in a transaction block: BEGIN changes nothing,
    /// COMMIT and ROLLBACK end the transaction there, and the first error stops the rest and aborts the transaction.
    pub async fn run(&self, sql: &str, dialect: SqlDialect) -> Script {
        let mut script = Script { ran: Vec::new(), error: None };
        let statements = match plan::statements(sql, plan::planned_as(dialect)) {
            Ok(statements) => statements,
            Err(error) => {
                self.abort(&error).await;
                script.error = Some(error);
                return script;
            }
        };
        for statement in statements {
            let mut ends = false;
            let ran = match &statement {
                Statement::Statement(control) => match &**control {
                    ast::Statement::StartTransaction { modes, modifier: None, .. } if modes.is_empty() => {
                        warn!("there is already a transaction in progress");
                        Ok(Ran::Began)
                    }
                    ast::Statement::Commit { chain: false, modifier: None, .. } => {
                        ends = true;
                        self.commit().await.map(|()| Ran::Committed)
                    }
                    ast::Statement::Rollback { chain: false, savepoint: None } => {
                        self.rollback().await;
                        Ok(Ran::RolledBack)
                    }
                    ast::Statement::StartTransaction { .. }
                    | ast::Statement::Commit { .. }
                    | ast::Statement::Rollback { .. }
                    | ast::Statement::Savepoint { .. }
                    | ast::Statement::ReleaseSavepoint { .. } => {
                        Err(LinkError::not_implemented(format!("{control}: only BEGIN, COMMIT and ROLLBACK are")))
                    }
                    _ => self.statement(statement, None, dialect).await,
                },
                _ => self.statement(statement, None, dialect).await,
            };
            match ran {
                Ok(ran) => script.ran.push(ran),
                Err(error) => {
                    // A COMMIT that fails has ended its transaction; the next is not aborted.
                    if !ends {
                        self.abort(&error).await;
                    }
                    script.error = Some(error);
                    break;
                }
            }
        }
        script
    }

    /// Rolls back, unless it already has, so that what follows fails until ROLLBACK.
    async fn abort(&self, error: &LinkError) {
        let current = self.current.lock().await;
        if current.transaction.open.ensure_not_rolled_back().is_ok() {
            current
                .transaction
                .roll_back_unless_committing(Ending::rolled_back(Outcome::Error, Some(error.message.clone())));
        }
    }

    /// Once begun it ends, if its caller stops waiting too.
    pub async fn commit(&self) -> Result<(), LinkError> {
        let transaction = std::mem::replace(&mut *self.current.lock().await, self.fresh()).transaction;
        let busy = transaction.begin_work()?;
        let committing = transaction.begin_commit();
        let ending = async move {
            let done = commit(&transaction).await;
            if done.is_err() {
                transaction.open.roll_back();
            }
            transaction.log.end(match &done {
                Ok(()) => Ending::committed(),
                Err(error) => Ending { verb: "commit", outcome: Outcome::Error, error: Some(error.message.clone()) },
            });
            drop((committing, busy));
            done
        };
        tokio::spawn(context::scope(self.scope(), ending)).await.unwrap_or_else(|panic| {
            log_panic("a COMMIT", &*panic.into_panic());
            Err(LinkError::bug("n6k-fusion failed on this COMMIT: what was written may or may not be saved"))
        })
    }

    pub async fn rollback(&self) {
        let transaction = std::mem::replace(&mut *self.current.lock().await, self.fresh()).transaction;
        transaction.roll_back_unless_committing(Ending::rolled_back(Outcome::Ok, None));
    }

    /// `writes`, if given, is what it must do.
    async fn statement(
        &self,
        statement: Statement,
        writes: Option<bool>,
        dialect: SqlDialect,
    ) -> Result<Ran, LinkError> {
        let mut current = self.current.lock().await;
        let transaction = Arc::clone(&current.transaction);
        let _busy = transaction.begin_work()?;
        if !std::mem::replace(&mut current.watched, true) {
            self.watcher.add(&transaction);
        }
        transaction.log.start(&self.served.events, &self.context);
        let facts = Arc::<Facts>::default();
        let entry = self.served.events.start(Kind::Statement, &self.context);
        let mut logged = Logged { entry, facts: Arc::clone(&facts), transaction: Arc::clone(&transaction) };
        let mut stopped = Stopped(Some(Arc::clone(&transaction)));
        let work = async {
            let planned = self.prepare(statement, writes, dialect, &transaction).await.map_err(|e| (e, false))?;
            self.perform(planned, &transaction, &facts).await.map_err(|e| (e, true))
        };
        let ran = AssertUnwindSafe(context::scope(self.scope(), work)).catch_unwind().await.unwrap_or_else(|panic| {
            log_panic("a statement", &*panic);
            Err((LinkError::bug("n6k-fusion failed on this statement"), true))
        });
        stopped.0 = None;
        match ran {
            Ok(ran) => {
                logged.end(Outcome::Ok, None);
                Ok(ran)
            }
            // Nothing ran: the transaction goes on.
            Err((error, false)) => {
                logged.end(Outcome::Error, Some(error.message.clone()));
                Err(error)
            }
            Err((error, true)) => {
                transaction
                    .roll_back_unless_committing(Ending::rolled_back(Outcome::Error, Some(error.message.clone())));
                drop(logged);
                Err(error)
            }
        }
    }

    async fn prepare(
        &self,
        statement: Statement,
        writes: Option<bool>,
        dialect: SqlDialect,
        transaction: &ClientTransaction,
    ) -> Result<(Planned, Vec<String>), LinkError> {
        transaction.open.ensure_not_rolled_back()?;
        let (open, gone) = self.served.bound(&self.context);
        let names: Vec<&String> = open.iter().map(|(name, _)| name).chain(gone.iter().map(|(name, _)| name)).collect();
        let default = match names[..] {
            [only] => Some(only.clone()),
            _ => None,
        };
        self.core.serve(open);
        let dialect = plan::planned_as(dialect);
        let (planned, named) = plan::plan(&self.core, &gone, default.as_deref(), statement, dialect).await?;
        match (&planned, writes) {
            (Planned::Read(..), Some(true)) => Err(LinkError::invalid_input("this writes nothing: run it with query")),
            (Planned::Write(_), Some(false)) => Err(LinkError::invalid_input("this writes: run it with execute")),
            _ => Ok((planned, named)),
        }
    }

    async fn perform(
        &self,
        (planned, named): (Planned, Vec<String>),
        transaction: &ClientTransaction,
        facts: &Facts,
    ) -> Result<Ran, LinkError> {
        let _ = facts.tables.set(named);
        match planned {
            Planned::Read(plan, _lent) => {
                let _ = facts.verb.set("select");
                let names = names_of(&plan);
                let read = transaction.open.read(&self.core, *plan).await?;
                let (mut batches, mut kept) = (Vec::new(), RowReservation::default());
                let mut stream = read.batches;
                while let Some(batch) = stream.try_next().await? {
                    kept.add(&batch)?;
                    batches.push(batch);
                }
                let schema = called(&read.schema, &names);
                let batches = batches
                    .into_iter()
                    .map(|batch| RecordBatch::try_new(Arc::clone(&schema), batch.columns().to_vec()));
                let batches =
                    batches.collect::<Result<Vec<_>, _>>().map_err(|e| LinkError::invalid_input(e.to_string()))?;
                let rows = Rows { schema, batches, _kept: kept };
                facts.sent.fetch_add(rows.count() as u64, Ordering::SeqCst);
                Ok(Ran::Rows(rows))
            }
            Planned::Write(change) => {
                let verb = change.write.verb();
                let _ = facts.verb.set(verb);
                let count = match transaction.open.write(&self.core, *change).await? {
                    Written::Count(count) => count,
                    Written::Rows(_) => return Err(LinkError::invalid_input("a write gave rows it was not asked for")),
                };
                facts.written.fetch_add(count, Ordering::SeqCst);
                Ok(Ran::Written { verb, count })
            }
        }
    }
}

/// Rolls back the transaction of a statement whose caller stopped waiting for it.
struct Stopped(Option<Arc<ClientTransaction>>);

impl Drop for Stopped {
    fn drop(&mut self) {
        if let Some(transaction) = self.0.take() {
            transaction.roll_back_unless_committing(Ending::rolled_back(Outcome::Cancelled, None));
        }
    }
}

/// What a statement of `run` did.
pub enum Ran {
    Rows(Rows),
    Written { verb: &'static str, count: u64 },
    Began,
    Committed,
    RolledBack,
}

/// What `run` did, statement by statement, until `error`.
pub struct Script {
    pub ran: Vec<Ran>,
    pub error: Option<LinkError>,
}

fn one(sql: &str, dialect: SqlDialect) -> Result<Statement, LinkError> {
    let mut statements = plan::statements(sql, plan::planned_as(dialect))?;
    match statements.len() {
        1 => Ok(statements.remove(0)),
        0 => Err(LinkError::invalid_input("there is no statement")),
        _ => Err(LinkError::invalid_input("this is more than one statement: run it with run")),
    }
}
