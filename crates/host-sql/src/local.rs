//! SQL from the host, in this process, run as a client with its context would run it: one transaction at a time, until
//! `commit` or `rollback`, or a transaction for each statement.

use std::any::Any;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::sql::parser::Statement;
use futures::{FutureExt, TryStreamExt};
use log::warn;
use n6k_fusion_common::clock::Clock;
use n6k_fusion_common::context::{self, Context, Scope};
use n6k_fusion_common::memory::{self, ClientMemory, Reservation, RowReservation};
use n6k_fusion_common::wire::plan::{From, Slice, Work, said};
use n6k_fusion_core::{Core, Lent};
use n6k_fusion_protocol::extension::{Relation as _, Series};
use n6k_fusion_protocol::limits::DatabaseLimits;
use n6k_fusion_protocol::plan::{self, Uses};
use n6k_fusion_protocol::provider::{self, Written};
use n6k_fusion_serving::error::{LinkError, log_panic};
use n6k_fusion_serving::event::{Ending, Facts, Kind, Outcome};
use n6k_fusion_serving::idle::{ClientTransaction, IdleWatcher};
use n6k_fusion_serving::places::{Wants, query_time};
use n6k_fusion_serving::run::{Logged, commit};
use n6k_fusion_serving::served::Served;
use n6k_fusion_serving::sql::{Planned, SqlDialect, called, names_of};
use n6k_fusion_serving::work::{PLAN_BYTES, change, prepare, whole};
use tokio::runtime::Handle;
use tokio::sync::Mutex;

use crate::dialect;
use crate::parse::{Control, control};
use crate::tables::Tables;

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
    /// Since BEGIN, which counts only with `autocommit`.
    in_block: bool,
}

impl Current {
    fn fresh(runtime: &Handle) -> Self {
        Self { transaction: Arc::new(ClientTransaction::new(runtime.clone())), watched: false, in_block: false }
    }
}

pub struct Local {
    served: Arc<Served>,
    context: Context,
    kept: Option<Arc<dyn Any + Send + Sync>>,
    memory: Arc<ClientMemory>,
    wants: Wants,
    watcher: IdleWatcher,
    core: Core,
    runtime: Handle,
    autocommit: bool,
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
        Self {
            wants: served.parallel.wants(),
            served,
            context,
            kept: None,
            memory,
            watcher,
            core: Core::default(),
            runtime,
            autocommit: false,
            current,
        }
    }

    /// `kept` is there for the callbacks its statements run.
    pub fn with_kept(mut self, kept: Arc<dyn Any + Send + Sync>) -> Self {
        self.kept = Some(kept);
        self
    }

    /// Outside BEGIN, each statement is a transaction of its own.
    pub fn with_autocommit(mut self) -> Self {
        self.autocommit = true;
        self
    }

    /// For one statement.
    fn scope(&self) -> Scope {
        Scope {
            context: Arc::clone(&self.context),
            memory: Arc::clone(&self.memory),
            query_cores: self.served.query_cores,
            clock: Arc::new(Clock::new(self.served.query_time)),
            kept: self.kept.clone(),
        }
    }

    fn fresh(&self) -> Current {
        Current::fresh(&self.runtime)
    }

    /// The rows of a statement that writes nothing.
    pub async fn query(&self, sql: &str, dialect: SqlDialect) -> Result<Rows, LinkError> {
        match self.statement(Asked::Sql(one(sql, dialect)?, Some(false), dialect)).await? {
            Ran::Rows(rows) => Ok(rows),
            _ => unreachable!("a read gives rows"),
        }
    }

    /// How many rows a statement that writes wrote.
    pub async fn execute(&self, sql: &str, dialect: SqlDialect) -> Result<u64, LinkError> {
        match self.statement(Asked::Sql(one(sql, dialect)?, Some(true), dialect)).await? {
            Ran::Written { count, .. } => Ok(count),
            _ => unreachable!("a write gives a count"),
        }
    }

    /// Each statement of `sql` in turn, as Postgres runs a simple query in a transaction block: BEGIN changes nothing,
    /// COMMIT and ROLLBACK end the transaction there, and the first error stops the rest and aborts the transaction.
    /// With `autocommit`, BEGIN opens that block, and outside it an error undoes only its own statement.
    pub async fn run(&self, sql: &str, dialect: SqlDialect) -> Script {
        let mut script = Script { ran: Vec::new(), error: None };
        let statements = match dialect::statements(sql, dialect) {
            Ok(statements) => statements,
            Err(error) => {
                self.abort(&error).await;
                script.error = Some(error);
                return script;
            }
        };
        for statement in statements {
            let mut ends = false;
            let ran = match control(&statement) {
                Ok(Some(Control::Begin)) => {
                    self.begin().await;
                    Ok(Ran::Began)
                }
                Ok(Some(Control::Commit)) => {
                    ends = true;
                    self.commit().await.map(|()| Ran::Committed)
                }
                Ok(Some(Control::Rollback)) => {
                    self.rollback().await;
                    Ok(Ran::RolledBack)
                }
                Ok(None) => self.statement(Asked::Sql(statement, None, dialect)).await,
                Err(error) => Err(error),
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

    async fn begin(&self) {
        let mut current = self.current.lock().await;
        if self.is_alone(&current) {
            *current = Current { in_block: true, ..self.fresh() };
        } else {
            warn!("there is already a transaction in progress");
        }
    }

    /// Whether the next statement is a transaction of its own.
    fn is_alone(&self, current: &Current) -> bool {
        self.autocommit && !current.in_block
    }

    /// The plan of a statement, as `run_plan` takes it. Nothing runs, and the transaction goes on.
    pub async fn compile(&self, sql: &str, dialect: SqlDialect) -> Result<String, LinkError> {
        let compiled = AssertUnwindSafe(context::scope(self.scope(), self.plan_of(sql, dialect))).catch_unwind().await;
        compiled.unwrap_or_else(|panic| {
            log_panic("a statement", &*panic);
            Err(LinkError::bug("n6k-fusion failed on this statement"))
        })
    }

    async fn plan_of(&self, sql: &str, dialect: SqlDialect) -> Result<String, LinkError> {
        let statement = one(sql, dialect)?;
        let (open, gone) = self.served.bound(&self.context);
        let default = only(open.iter().map(|(name, _)| name).chain(gone.iter().map(|(name, _)| name)));
        // A statement may be running on `self.core`.
        let core = Core::new(open);
        let Planned { mut work, lent } =
            dialect::plan(statement, dialect, Tables::new(&core, &gone, default.as_deref())).await?;
        if !lent.is_empty() {
            return Err(LinkError::not_implemented("n6k-fusion makes no plan of metadata: run the SQL"));
        }
        let (uses, declared) = match &mut work {
            Work::Read(read) => (plan::walk(read, |_| {})?, read.extensions.clone()),
            Work::Write(written) => {
                let uses = match &mut written.source {
                    Some(From::Relation(source)) => plan::walk_relation(source, &written.declared, |_| {})?,
                    _ => Uses::default(),
                };
                (uses, written.declared.clone())
            }
        };
        if uses.relations.contains(&format!("crossing.{}", Series::NAME)) {
            let what = "n6k-fusion makes no plan of generate_series or range: run the SQL";
            return Err(LinkError::not_implemented(what));
        }
        Ok(said(vec![Slice { id: 0, work }], declared)?.to_string())
    }

    /// A plan as a client sends it, of one relation. An error is as in `run`.
    pub async fn run_plan(&self, plan: &str) -> Result<Ran, LinkError> {
        let ran = self.statement(Asked::Plan(plan)).await;
        if let Err(error) = &ran {
            self.abort(error).await;
        }
        ran
    }

    /// Rolls back, unless it already has, so that what follows fails until ROLLBACK.
    async fn abort(&self, error: &LinkError) {
        let current = self.current.lock().await;
        if self.is_alone(&current) {
            return;
        }
        if current.transaction.open.ensure_not_rolled_back().is_ok() {
            current
                .transaction
                .roll_back_unless_committing(Ending::rolled_back(Outcome::Error, Some(error.message.clone())));
        }
    }

    pub async fn commit(&self) -> Result<(), LinkError> {
        let transaction = {
            let mut current = self.current.lock().await;
            if self.is_alone(&current) {
                return Ok(());
            }
            std::mem::replace(&mut *current, self.fresh()).transaction
        };
        self.save(transaction).await
    }

    /// Once begun it ends, if its caller stops waiting too.
    async fn save(&self, transaction: Arc<ClientTransaction>) -> Result<(), LinkError> {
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

    async fn statement(&self, asked: Asked<'_>) -> Result<Ran, LinkError> {
        let mut current = self.current.lock().await;
        if !self.is_alone(&current) {
            return self.run_in(&mut current, asked).await;
        }
        // Its caller may have stopped waiting for the one before.
        *current = self.fresh();
        let ran = self.run_in(&mut current, asked).await;
        let transaction = std::mem::replace(&mut *current, self.fresh()).transaction;
        match ran {
            Ok(ran) => self.save(transaction).await.map(|()| ran),
            Err(error) => {
                transaction
                    .roll_back_unless_committing(Ending::rolled_back(Outcome::Error, Some(error.message.clone())));
                Err(error)
            }
        }
    }

    async fn run_in(&self, current: &mut Current, asked: Asked<'_>) -> Result<Ran, LinkError> {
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
            let reading = memory::reservation();
            let clock = context::clock();
            let planned = clock.run(self.prepare(asked, &reading, &transaction, &facts)).await;
            let (planned, limits) = planned.map_err(LinkError::from).flatten().map_err(|e| (e, false))?;
            query_time(&limits).inspect(|most| clock.limit_to(*most));
            let places = transaction.open.places(&self.wants.on(&limits), true).await;
            let _places = places.map_err(|e| (e.into(), false))?;
            let ran = clock.run(self.perform(planned, &transaction, &facts)).await;
            ran.map_err(LinkError::from).flatten().map_err(|e| (e, true))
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
        asked: Asked<'_>,
        reading: &Reservation,
        transaction: &ClientTransaction,
        facts: &Facts,
    ) -> Result<(Planned, Vec<Arc<DatabaseLimits>>), LinkError> {
        transaction.open.ensure_not_rolled_back()?;
        let (open, gone) = self.served.bound(&self.context);
        let default = only(open.iter().map(|(name, _)| name).chain(gone.iter().map(|(name, _)| name)));
        self.core.serve(open);
        let mut planned = match asked {
            Asked::Sql(statement, writes, dialect) => {
                let planned =
                    dialect::plan(statement, dialect, Tables::new(&self.core, &gone, default.as_deref())).await?;
                match (&planned.work, writes) {
                    (Work::Read(_), Some(true)) => {
                        return Err(LinkError::invalid_input("this writes nothing: run it with query"));
                    }
                    (Work::Write(_), Some(false)) => {
                        return Err(LinkError::invalid_input("this writes: run it with execute"));
                    }
                    _ => planned,
                }
            }
            Asked::Plan(plan) => {
                reading.try_grow(plan.len().saturating_mul(PLAN_BYTES))?;
                Planned { work: whole(plan)?, lent: Vec::new() }
            }
        };
        let lent: Vec<&Lent> = planned.lent.iter().collect();
        let limits = prepare([&mut planned.work], &lent, &self.core, default.as_deref(), &gone, facts)?;
        drop(lent);
        Ok((planned, limits))
    }

    async fn perform(
        &self,
        Planned { work, lent: _lent }: Planned,
        transaction: &ClientTransaction,
        facts: &Facts,
    ) -> Result<Ran, LinkError> {
        match work {
            Work::Read(plan) => {
                let names = names_of(&plan);
                let read = transaction.open.read(&self.core, *plan).await?;
                let rows = held(read, &names).await?;
                facts.sent.fetch_add(rows.count() as u64, Ordering::SeqCst);
                Ok(Ran::Rows(rows))
            }
            Work::Write(written) => {
                let (verb, returning) = (written.write.verb(), written.write.returning.clone());
                let change = change(*written, None, false, false)?;
                match transaction.open.write(&self.core, change).await? {
                    Written::Count(count) => {
                        facts.written.fetch_add(count, Ordering::SeqCst);
                        Ok(Ran::Written { verb, count })
                    }
                    Written::Rows(rows) => {
                        let rows = held(rows, &returning).await?;
                        facts.written.fetch_add(rows.count() as u64, Ordering::SeqCst);
                        Ok(Ran::Rows(rows))
                    }
                }
            }
        }
    }
}

/// The one of `names`, if there is no other.
fn only<'a>(mut names: impl Iterator<Item = &'a String>) -> Option<String> {
    names.next().filter(|_| names.next().is_none()).cloned()
}

enum Asked<'a> {
    /// What it must do, if that is given: whether it writes.
    Sql(Statement, Option<bool>, SqlDialect),
    Plan(&'a str),
}

/// All of `read`, its columns called `names`.
async fn held(read: provider::Rows, names: &[String]) -> Result<Rows, LinkError> {
    let (mut batches, mut kept) = (Vec::new(), RowReservation::default());
    let mut stream = read.batches;
    while let Some(batch) = stream.try_next().await? {
        kept.add(&batch)?;
        batches.push(batch);
    }
    let schema = called(&read.schema, names);
    let batches = batches.into_iter().map(|batch| RecordBatch::try_new(Arc::clone(&schema), batch.columns().to_vec()));
    let batches = batches.collect::<Result<Vec<_>, _>>().map_err(|e| LinkError::invalid_input(e.to_string()))?;
    Ok(Rows { schema, batches, _kept: kept })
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
    let mut statements = dialect::statements(sql, dialect)?;
    match statements.len() {
        1 => Ok(statements.remove(0)),
        0 => Err(LinkError::invalid_input("there is no statement")),
        _ => Err(LinkError::invalid_input("this is more than one statement: run it with run")),
    }
}
