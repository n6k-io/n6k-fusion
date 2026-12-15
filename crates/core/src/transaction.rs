//! A client's transaction, over the databases it uses.

use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::error::{DataFusionError, Result};

/// One database's part of a client transaction. Dropped without `commit`, it rolls back.
#[async_trait]
pub trait Transaction: Any + Send + Sync {
    async fn commit(&self) -> Result<()>;
}

/// The upstream transactions of one client transaction, by served database; each begins on first use.
/// Links the client gives the same `txn` share one of these.
#[derive(Default)]
pub struct Transactions {
    open: Mutex<HashMap<String, Arc<dyn Transaction>>>,
    rolled_back: AtomicBool,
    written: Mutex<Option<Written>>,
}

/// The one database a transaction has written: more would need two-phase commit.
struct Written {
    database: String,
    transactional: bool,
}

/// A statement the transaction cannot take without risking what its `COMMIT` promises.
#[derive(Debug, thiserror::Error)]
pub enum NotAllowed {
    #[error("{0:?} does not support transactions: COMMIT before using it again")]
    Again(String),
    #[error("cannot write to {0:?} and {1:?} in one transaction: {2:?} does not support transactions")]
    Alone(String, String, String),
    #[error("cannot write to {0:?} and {1:?} in one transaction: that needs two-phase commit, which n6k-fusion does not do yet")]
    TwoPhase(String, String),
}

impl Transactions {
    pub fn is_empty(&self) -> bool {
        self.open.lock().expect("transactions lock poisoned").is_empty()
    }

    /// `database`'s, which `new` makes on first use. A database always asks for the same `T`.
    pub fn of<T: Transaction>(&self, database: &str, new: impl FnOnce() -> T) -> Arc<T> {
        let mut transactions = self.open.lock().expect("transactions lock poisoned");
        let transaction = transactions.entry(database.to_owned()).or_insert_with(|| Arc::new(new()));
        let transaction: Arc<dyn Any + Send + Sync> = Arc::clone(transaction) as _;
        transaction.downcast().expect("a database's transactions are of one type")
    }

    fn take(&self) -> Vec<Arc<dyn Transaction>> {
        self.open.lock().expect("transactions lock poisoned").drain().map(|(_, t)| t).collect()
    }

    /// Each is dropped, so rolls back, once the last statement using it has gone.
    pub fn roll_back(&self) {
        self.rolled_back.store(true, Ordering::SeqCst);
        self.take();
    }

    /// An error if a link has rolled back: what others did is gone, so none may go on or commit.
    pub fn check(&self) -> Result<()> {
        if self.rolled_back.load(Ordering::SeqCst) {
            return Err(DataFusionError::Execution("the transaction was rolled back".to_owned()));
        }
        Ok(())
    }

    /// Before a statement reads `database`: without transactions, a read would miss what was written.
    pub fn may_read(&self, database: &str) -> Result<(), NotAllowed> {
        match &*self.written.lock().expect("written lock poisoned") {
            Some(w) if !w.transactional && w.database == database => Err(NotAllowed::Again(database.to_owned())),
            _ => Ok(()),
        }
    }

    /// Before a write to `database`, which `transactional` says has transactions. Without, it is written
    /// once, at COMMIT, and alone: should another write then fail, it could not be undone.
    pub fn may_write(&self, database: &str, transactional: bool) -> Result<(), NotAllowed> {
        let mut written = self.written.lock().expect("written lock poisoned");
        let Some(before) = &*written else {
            *written = Some(Written { database: database.to_owned(), transactional });
            return Ok(());
        };
        let (first, second) = (before.database.clone(), database.to_owned());
        match (first == second, before.transactional, transactional) {
            (true, true, _) => Ok(()),
            (true, false, _) => Err(NotAllowed::Again(second)),
            (false, false, _) => Err(NotAllowed::Alone(first.clone(), second, first)),
            (false, true, false) => Err(NotAllowed::Alone(first, second.clone(), second)),
            (false, true, true) => Err(NotAllowed::TwoPhase(first, second)),
        }
    }

    pub async fn commit(&self) -> Result<()> {
        for transaction in self.take() {
            transaction.commit().await?;
        }
        Ok(())
    }
}
