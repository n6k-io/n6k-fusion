//! A client's transaction, over the databases it uses.

use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::error::{DataFusionError, Result};
use tokio::sync::OnceCell;

use crate::database::{Commits, Database};
use crate::error::of_database;

/// One database's part of a client transaction. Dropped without `commit`, it rolls back.
#[async_trait]
pub trait Transaction: Any + Send + Sync {
    async fn commit(&self) -> Result<()>;
}

/// `transaction` as the database that began it made it.
pub fn of<T: Transaction>(transaction: Arc<dyn Transaction>) -> Result<Arc<T>> {
    let transaction: Arc<dyn Any + Send + Sync> = transaction;
    transaction.downcast::<T>().map_err(|_| DataFusionError::Internal("another database's transaction".to_owned()))
}

/// A database's, once it has begun.
type Part = OnceCell<Arc<dyn Transaction>>;

/// The upstream transactions of one client transaction, by served database; each begins on first use.
/// Links the client gives the same `txn` share one of these.
#[derive(Default)]
pub struct Transactions {
    open: Mutex<HashMap<String, Arc<Part>>>,
    rolled_back: AtomicBool,
    written: Mutex<Option<Written>>,
}

/// The one database a transaction has written: more would need two-phase commit.
struct Written {
    database: String,
    commits: Commits,
}

/// A statement the transaction cannot take without risking what its `COMMIT` promises.
#[derive(Debug, thiserror::Error)]
pub enum NotAllowed {
    #[error("{0:?} does not support transactions: COMMIT before using it again")]
    Again(String),
    #[error("cannot write to {0:?} and {1:?} in one transaction: {2:?} does not support transactions")]
    Alone(String, String, String),
    #[error(
        "cannot write to {0:?} and {1:?} in one transaction: that needs two-phase commit, which n6k-fusion does not do yet"
    )]
    TwoPhase(String, String),
}

impl Transactions {
    pub fn is_empty(&self) -> bool {
        self.open.lock().expect("transactions lock poisoned").is_empty()
    }

    /// The part of the database served as `name`.
    pub async fn get_or_begin(&self, name: &str, database: &dyn Database) -> Result<Arc<dyn Transaction>> {
        let part =
            Arc::clone(self.open.lock().expect("transactions lock poisoned").entry(name.to_owned()).or_default());
        part.get_or_try_init(|| database.begin(false)).await.cloned()
    }

    fn take(&self) -> Vec<(String, Arc<dyn Transaction>)> {
        let mut open = self.open.lock().expect("transactions lock poisoned");
        open.drain().filter_map(|(name, part)| Some((name, part.get()?.clone()))).collect()
    }

    /// Each is dropped, so rolls back, once the last statement using it has gone.
    pub fn roll_back(&self) {
        self.rolled_back.store(true, Ordering::SeqCst);
        self.take();
    }

    /// An error if a link has rolled back: what others did is gone, so none may go on or commit.
    pub fn ensure_not_rolled_back(&self) -> Result<()> {
        if self.rolled_back.load(Ordering::SeqCst) {
            return Err(DataFusionError::Execution("the transaction was rolled back".to_owned()));
        }
        Ok(())
    }

    /// Before a statement reads `database`: without transactions, a read would miss what was written.
    pub fn may_read(&self, database: &str) -> Result<(), NotAllowed> {
        match &*self.written.lock().expect("written lock poisoned") {
            Some(w) if w.commits == Commits::Alone && w.database == database => {
                Err(NotAllowed::Again(database.to_owned()))
            }
            _ => Ok(()),
        }
    }

    /// Before a write to `database`, which commits as `commits` says. Without transactions, it is written
    /// once, at COMMIT, and alone: should another write then fail, it could not be undone.
    pub fn claim_write(&self, database: &str, commits: Commits) -> Result<(), NotAllowed> {
        let mut written = self.written.lock().expect("written lock poisoned");
        let Some(before) = &*written else {
            *written = Some(Written { database: database.to_owned(), commits });
            return Ok(());
        };
        let (first, second) = (before.database.clone(), database.to_owned());
        match (first == second, before.commits != Commits::Alone, commits != Commits::Alone) {
            (true, true, _) => Ok(()),
            (true, false, _) => Err(NotAllowed::Again(second)),
            (false, false, _) => Err(NotAllowed::Alone(first.clone(), second, first)),
            (false, true, false) => Err(NotAllowed::Alone(first, second.clone(), second)),
            (false, true, true) => Err(NotAllowed::TwoPhase(first, second)),
        }
    }

    pub async fn commit(&self) -> Result<()> {
        for (name, transaction) in self.take() {
            transaction.commit().await.map_err(|error| of_database(&name, &[], error))?;
        }
        Ok(())
    }
}
