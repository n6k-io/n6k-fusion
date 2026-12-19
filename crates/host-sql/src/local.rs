//! SQL from the host, in this process, run as a client with its context would run it: one transaction at a time, until
//! `commit` or `rollback`.

use std::any::Any;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use futures::FutureExt;
use tokio::runtime::Handle;
use tokio::sync::Mutex;

use crate::plan::{self, Planned};
use n6k_fusion_core::context::{self, Context, Scope};
use n6k_fusion_core::database::Database;
use n6k_fusion_core::error::of_database;
use n6k_fusion_core::grants::warn_aside;
use n6k_fusion_core::memory::ClientMemory;
use n6k_fusion_core::transaction::Transactions;
use n6k_fusion_core::write::{Output, Plan, Rows, Source};
use n6k_fusion_crossing::error::{LinkError, log_panic};
use n6k_fusion_crossing::event::{Ending, Facts, Kind, Outcome};
use n6k_fusion_crossing::idle::{ClientTransaction, IdleWatcher};
use n6k_fusion_crossing::run::{Logged, begin_write, collected, commit, granted_write, noted, source_within};
use n6k_fusion_crossing::served::{Served, State};
use n6k_fusion_crossing::session::{Name, Session};

struct Current {
    transaction: Arc<ClientTransaction>,
    /// The idle watcher has it.
    watched: bool,
}

impl Current {
    fn fresh() -> Self {
        Self { transaction: Arc::default(), watched: false }
    }
}

/// A database, by the name it is served as.
type Named = (String, Arc<dyn Database>);

pub struct Local {
    served: Arc<Served>,
    context: Context,
    kept: Option<Arc<dyn Any + Send + Sync>>,
    memory: Arc<ClientMemory>,
    watcher: IdleWatcher,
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
        Self { served, context, kept: None, memory, watcher, current: Mutex::new(Current::fresh()) }
    }

    /// `kept` is there for the callbacks its statements run.
    pub fn with_kept(mut self, kept: Arc<dyn Any + Send + Sync>) -> Self {
        self.kept = Some(kept);
        self
    }

    fn scope(&self) -> Scope {
        Scope { context: Arc::clone(&self.context), memory: Arc::clone(&self.memory) as _, kept: self.kept.clone() }
    }

    /// The rows of a statement that writes nothing.
    pub async fn query(&self, sql: &str) -> Result<Rows, LinkError> {
        match self.run(sql, false).await? {
            Ran::Rows(rows) => Ok(rows),
            Ran::Count(_) => unreachable!("a read gives rows"),
        }
    }

    /// How many rows a statement that writes wrote.
    pub async fn execute(&self, sql: &str) -> Result<u64, LinkError> {
        match self.run(sql, true).await? {
            Ran::Count(count) => Ok(count),
            Ran::Rows(_) => unreachable!("a write gives a count"),
        }
    }

    /// Once begun it ends, if its caller stops waiting too.
    pub async fn commit(&self) -> Result<(), LinkError> {
        let transaction = std::mem::replace(&mut *self.current.lock().await, Current::fresh()).transaction;
        let busy = transaction.begin_work()?;
        let committing = transaction.begin_commit();
        let ending = async move {
            let done = commit(&transaction.transactions).await;
            if done.is_err() {
                transaction.transactions.roll_back();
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
            Err(LinkError::invalid_input("n6k-fusion failed on this COMMIT: what was written may or may not be saved"))
        })
    }

    pub async fn rollback(&self) {
        let transaction = std::mem::replace(&mut *self.current.lock().await, Current::fresh()).transaction;
        transaction.roll_back_unless_committing(Ending::rolled_back(Outcome::Ok, None));
    }

    async fn run(&self, sql: &str, writes: bool) -> Result<Ran, LinkError> {
        let mut current = self.current.lock().await;
        if !std::mem::replace(&mut current.watched, true) {
            self.watcher.add(&current.transaction);
        }
        let transaction = Arc::clone(&current.transaction);
        let _busy = transaction.begin_work()?;
        transaction.log.start(&self.served.events, &self.context);
        let facts = Arc::<Facts>::default();
        let entry = self.served.events.start(Kind::Statement, &self.context);
        let mut logged = Logged { entry, facts: Arc::clone(&facts), transaction: Arc::clone(&transaction) };
        let mut stopped = Stopped(Some(Arc::clone(&transaction)));
        let transactions = &transaction.transactions;
        let work = async {
            let (session, planned, read) = self.prepare(sql, writes, transactions).await.map_err(|e| (e, false))?;
            Self::perform(&session, planned, &read, transactions, &facts).await.map_err(|e| (e, true))
        };
        let ran = AssertUnwindSafe(context::scope(self.scope(), work)).catch_unwind().await.unwrap_or_else(|panic| {
            log_panic("a statement", &*panic);
            Err((LinkError::invalid_input("n6k-fusion failed on this statement"), true))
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

    /// Those there for the context, and those of them that cannot be used, and why.
    fn databases(&self) -> (Vec<Named>, Vec<(String, String)>) {
        let (mut open, mut gone) = (Vec::new(), Vec::new());
        for name in self.served.names(&self.context) {
            let Some(source) = self.served.get(&name, &self.context) else { continue };
            match &source.state {
                State::Opening => gone.push((name.clone(), format!("{name} is not open yet"))),
                State::Failed(why) => gone.push((name, why.clone())),
                State::Open(database) => match database.bind(&self.context) {
                    Ok(bound) => open.push((name, bound.unwrap_or_else(|| Arc::clone(database)))),
                    Err(unbound) => {
                        warn_aside(format!("the host may not use {name}: {}", unbound.logged));
                        gone.push((name.clone(), format!("{name}: {}", unbound.told)));
                    }
                },
            }
        }
        (open, gone)
    }

    async fn prepare(
        &self,
        sql: &str,
        writes: bool,
        transactions: &Arc<Transactions>,
    ) -> Result<(Session, Planned, Vec<Name>), LinkError> {
        transactions.ensure_not_rolled_back()?;
        let (databases, gone) = self.databases();
        let names: Vec<&String> =
            databases.iter().map(|(name, _)| name).chain(gone.iter().map(|(name, _)| name)).collect();
        let default = match names[..] {
            [only] => Some(only.clone()),
            _ => None,
        };
        let session = Session::new(databases, gone, Some(transactions))?;
        let (planned, read) = plan::plan(&session, default.as_deref(), sql).await?;
        match (&planned, writes) {
            (Planned::Read(_), true) => return Err(LinkError::invalid_input("this writes nothing: run it with query")),
            (Planned::Write(_), false) => return Err(LinkError::invalid_input("this writes: run it with execute")),
            _ => {}
        }
        for (catalog, _, _) in &read {
            transactions.may_read(catalog)?;
        }
        Ok((session, planned, read))
    }

    async fn perform(
        session: &Session,
        planned: Planned,
        read: &[Name],
        transactions: &Transactions,
        facts: &Facts,
    ) -> Result<Ran, LinkError> {
        match planned {
            Planned::Read(plan) => {
                noted(facts, Vec::new(), read);
                let rows = collected(plan, Vec::new(), session).await?;
                facts.sent.fetch_add(rows.count() as u64, Ordering::SeqCst);
                Ok(Ran::Rows(rows))
            }
            Planned::Write(written) => {
                let verb = written.verb();
                let plan::Written { catalog, database, table, action, condition, source } = *written;
                noted(facts, vec![(format!("{catalog}.{}.{}", table.schema, table.name), verb)], read);
                let source = match source {
                    None => None,
                    Some(source) => Some(match source_within(&catalog, &source, session)? {
                        Some((pushed_down, _)) => pushed_down,
                        None => Source::Rows(collected(source, Vec::new(), session).await?),
                    }),
                };
                let mut write = granted_write(&*database, table.schema, table.name, action, condition);
                write.source = source;
                let begun = begin_write(transactions, &catalog, &*database, &write).await?;
                let tables = [write.name()];
                let named = |error| of_database(&catalog, &tables, error);
                let count = match database.execute(begun, Plan::Write(Box::new(write))).await.map_err(named)? {
                    Output::Count(count) => count as u64,
                    Output::Rows(_) => return Err(LinkError::invalid_input("a write gave rows it was not asked for")),
                };
                facts.written.fetch_add(count, Ordering::SeqCst);
                Ok(Ran::Count(count))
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

enum Ran {
    Rows(Rows),
    Count(u64),
}
