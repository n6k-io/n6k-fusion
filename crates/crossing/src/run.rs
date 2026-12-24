//! A statement's work, apart from the frames it comes and goes in: its commit, and what the host is told.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures::FutureExt;

use crate::error::{LinkError, log_panic};
use crate::event::{Facts, Outcome, PendingEvent};
use crate::idle::ClientTransaction;

pub async fn commit(transaction: &ClientTransaction) -> Result<(), LinkError> {
    match AssertUnwindSafe(transaction.open.commit()).catch_unwind().await {
        Ok(done) => Ok(done?),
        Err(panic) => {
            log_panic("a COMMIT", &*panic);
            Err(LinkError::invalid_input("n6k-fusion failed on this COMMIT: what was written may or may not be saved"))
        }
    }
}

/// What the host is told of a statement.
pub struct Logged {
    pub entry: PendingEvent,
    pub facts: Arc<Facts>,
    pub transaction: Arc<ClientTransaction>,
}

impl Logged {
    pub fn end(&mut self, outcome: Outcome, error: Option<String>) {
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
