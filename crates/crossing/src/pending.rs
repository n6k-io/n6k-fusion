//! Writes held until COMMIT.

use std::sync::{Arc, Mutex};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;

use n6k_fusion_core::context::blocking;
use crate::error::LinkError;
use n6k_fusion_core::database::{Deleter, Inserter, Updater};
use n6k_fusion_core::transaction::Transactions;

pub enum Change {
    Insert(Arc<dyn Inserter>),
    Update(Arc<dyn Updater>, Vec<String>),
    Delete(Arc<dyn Deleter>),
}

/// One statement's write, held until COMMIT.
pub struct PendingWrite {
    pub table: String,
    pub change: Change,
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
}

/// The writes one link holds: applied at its COMMIT, dropped at ROLLBACK. Other links of the transaction have
/// their own, and a `DirectWriter`'s writes are never here.
pub type Pending = Arc<Mutex<Vec<PendingWrite>>>;

/// Hands every pending write to its table, in statement order.
pub async fn apply(pending: Vec<PendingWrite>) -> Result<(), LinkError> {
    for write in pending {
        let table = write.table;
        let (verb, done) = match write.change {
            Change::Insert(inserter) => (
                "insert into",
                blocking(move || inserter.insert(write.schema, write.batches)).await,
            ),
            Change::Update(updater, columns) => (
                "update of",
                blocking(move || updater.update(write.schema, write.batches, columns)).await,
            ),
            Change::Delete(deleter) => (
                "delete from",
                blocking(move || deleter.delete(write.schema, write.batches)).await,
            ),
        };
        done.map_err(|e| LinkError::invalid_input(e.to_string()))?
            .map_err(|e| LinkError::invalid_input(format!("{verb} {table}: {e}")))?;
    }
    Ok(())
}

/// A transaction writes one database: the pending write or an upstream transaction's, never both.
pub async fn commit(pending: Vec<PendingWrite>, transactions: &Transactions) -> Result<(), LinkError> {
    transactions.check()?;
    apply(pending).await?;
    Ok(transactions.commit().await?)
}
