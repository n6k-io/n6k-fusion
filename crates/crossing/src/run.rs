//! A statement's work, apart from the frames it comes and goes in: reads, writes under grants, the transaction, and
//! what the host is told.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::logical_expr::{Expr, LogicalPlan};
use futures::{FutureExt, StreamExt};

use crate::error::{LinkError, log_panic};
use crate::event::{Facts, Outcome, PendingEvent};
use crate::idle::ClientTransaction;
use crate::session::{Name, Session};
use datafusion::arrow::datatypes::SchemaRef;
use n6k_fusion_core::database::Database;
use n6k_fusion_core::error::of_database;
use n6k_fusion_core::memory::RowReservation;
use n6k_fusion_core::split;
use n6k_fusion_core::transaction::{Transaction, Transactions};
use n6k_fusion_core::write::{Action, Rows, Source, Then, Write};

/// A transaction some link has rolled back cannot commit: what others did is gone.
pub async fn commit(transactions: &Transactions) -> Result<(), LinkError> {
    transactions.ensure_not_rolled_back()?;
    match AssertUnwindSafe(transactions.commit()).catch_unwind().await {
        Ok(done) => Ok(done?),
        Err(panic) => {
            log_panic("a COMMIT", &*panic);
            Err(LinkError::invalid_input("n6k-fusion failed on this COMMIT: what was written may or may not be saved"))
        }
    }
}

/// The write is of what its grants allow; which rows is for the database to apply.
pub fn check_granted(write: &Write) -> Result<(), LinkError> {
    let refuse = |what: &str| Err(LinkError::permission(format!("{} does not take {what}", write.name())));
    let does =
        |test: fn(&Then) -> bool| matches!(&write.action, Action::Merge(whens) if whens.iter().any(|w| test(&w.then)));
    for (asks, grant, what) in [
        (
            matches!(write.action, Action::Insert(_)) || does(|t| matches!(t, Then::Insert(_))),
            &write.insert_check,
            "inserts",
        ),
        (matches!(write.action, Action::Update(_)) || does(|t| matches!(t, Then::Update(_))), &write.update, "updates"),
        (matches!(write.action, Action::Delete) || does(|t| matches!(t, Then::Delete)), &write.delete, "deletes"),
    ] {
        if asks && !grant.given() {
            return refuse(what);
        }
    }
    // All but an INSERT tell which rows their condition holds for.
    let reads = write.returning || !matches!(write.action, Action::Insert(_));
    if reads && !write.select.given() {
        return refuse("this without the select grant");
    }
    Ok(())
}

/// `written`: the name and the verb of each write.
pub fn noted(facts: &Facts, written: Vec<(String, &'static str)>, read: &[Name]) {
    let mut verbs: Vec<&'static str> = written.iter().map(|(_, verb)| *verb).collect();
    verbs.dedup();
    let mut tables: Vec<String> = Vec::new();
    let read = read.iter().map(|(catalog, schema, table)| format!("{catalog}.{schema}.{table}"));
    for table in written.into_iter().map(|(table, _)| table).chain(read) {
        if !tables.contains(&table) {
            tables.push(table);
        }
    }
    let _ = facts.tables.set(tables);
    let _ = facts.verb.set(match verbs[..] {
        [] => "select",
        [verb] => verb,
        _ => "merge",
    });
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

/// What `logical` reads, all of it, counted beside `kept`.
pub async fn collected(
    logical: LogicalPlan,
    mut kept: Vec<Arc<RowReservation>>,
    session: &Session,
) -> Result<Rows, LinkError> {
    let schema = Arc::new(logical.schema().as_arrow().clone());
    let mut read = RowReservation::beside(&kept);
    let mut rows = session.context.execute_logical_plan(logical).await?.execute_stream().await?;
    let mut batches = Vec::new();
    while let Some(batch) = rows.next().await {
        let batch = batch?;
        read.add(&batch)?;
        batches.push(batch);
    }
    kept.push(Arc::new(read));
    let schema = batches.first().map_or(schema, RecordBatch::schema);
    Ok(Rows { schema, batches, kept })
}

/// A write of one statement alone, under the grants `database` has for its table; without a source.
pub fn granted_write(
    database: &dyn Database,
    schema: String,
    table: String,
    action: Action,
    condition: Option<Expr>,
) -> Write {
    let grant = |verb| database.grant(&schema, &table, verb);
    let check = |verb| database.write_policy(&schema, &table, verb);
    Write {
        continues: false,
        more: false,
        action,
        condition,
        source: None,
        returning: false,
        select: grant("select"),
        update: grant("update"),
        delete: grant("delete"),
        insert_check: check("insert"),
        update_check: check("update"),
        schema,
        table,
    }
}

/// The transaction `write` runs in, once its grants allow it.
pub async fn begin_write(
    transactions: &Transactions,
    catalog: &str,
    database: &dyn Database,
    write: &Write,
) -> Result<Arc<dyn Transaction>, LinkError> {
    check_granted(write)?;
    if !write.continues {
        // Only now: the statement's own reads, on other links, have fed the rows.
        transactions.claim_write(catalog, database.commits())?;
    }
    let tables = [write.name()];
    Ok(transactions.get_or_begin(catalog, database).await.map_err(|error| of_database(catalog, &tables, error))?)
}

/// `source` as a plan for the database of `catalog`, if that can read all of it itself.
pub fn source_within(
    catalog: &str,
    source: &LogicalPlan,
    session: &Session,
) -> Result<Option<(Source, SchemaRef)>, LinkError> {
    let optimised = session.context.state().optimize(source)?;
    let piece = split::piece(&optimised)?.filter(|(name, _)| name == catalog);
    Ok(piece.map(|(_, piece)| (Source::Plan(piece), Arc::new(source.schema().as_arrow().clone()))))
}
