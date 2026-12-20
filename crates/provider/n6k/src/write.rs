//! Writes to a remote's tables. New rows are checked before they are sent: to roll back is not enough, where a remote
//! hands them to its host's code before COMMIT.

use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::compute::{cast, concat_batches, filter_record_batch};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{Column as Named, DFSchema, TableReference};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::Expr;
use futures::TryStreamExt;
use n6k_fusion_core::changes::{Changes, Policies};
use n6k_fusion_core::database::TableInfo;
use n6k_fusion_core::error::{ErrorKind, ProviderError};
use n6k_fusion_core::memory::RowReservation;
use n6k_fusion_core::store::output;
use n6k_fusion_core::types::{self, Columns, Type};
use n6k_fusion_core::write::{
    Action, MERGE_ACTION, Matched, Output, ROW_ID, Rows, SOURCE, Source, TARGET, Then, When, Write, coerced,
};
use n6k_fusion_crossing::types::said;
use n6k_fusion_protocol::extension::{Clause, ClauseThen, ClauseWhen, Verb};
use serde_json::{Value as Json, json};

use crate::client::RemoteError;
use crate::plan::{
    Operation, Root, Scope, Source as RowsFrom, Statement, Write as Written, Writer, field, field_as,
    refuse_if_errors_could_reveal_hidden_rows,
};
use crate::transaction::Transaction;
use crate::types::{Column, substrait};
use crate::{N6kDatabase, condition, served};

fn refuse<T>(message: String) -> Result<T> {
    Err(ProviderError::of(ErrorKind::NotImplemented, message))
}

/// A write of rows that were worked out here.
pub struct Slice {
    verb: Verb,
    /// Its first columns are the keys of the rows it writes, unless it inserts them.
    rows: Rows,
    keys: Vec<String>,
    set: Vec<String>,
}

struct Target<'a> {
    table: &'a TableInfo,
    columns: &'a [Column],
}

impl Target<'_> {
    fn write(&self, verb: Verb) -> Written {
        Written {
            catalog: None,
            schema: self.table.schema.clone(),
            table: self.table.name.clone(),
            verb,
            merge: false,
            on_conflict: 0,
            target_columns: self.columns.iter().map(|c| c.name.clone()).collect(),
            source_width: 0,
            condition: None,
            set_columns: Vec::new(),
            values: Vec::new(),
            returning: Vec::new(),
            returning_types: Vec::new(),
            actions: Vec::new(),
        }
    }

    /// Has it answer with the rows it writes, of so many columns.
    fn add_returning(&self, write: &mut Written, merges: bool) -> usize {
        write.returning = self.columns.iter().map(|c| c.name.clone()).collect();
        write.returning_types = self.columns.iter().map(|c| c.remote.clone()).collect();
        if merges {
            write.returning.push(MERGE_ACTION.to_owned());
            write.returning_types.push(said(&Type::Text));
        }
        write.returning.len()
    }

    /// Whether a row the remote returns may be of types it is not served as.
    fn casts(&self) -> bool {
        self.columns.iter().any(|c| c.cast)
    }

    /// What a write answers with.
    fn answer_columns(&self, merges: bool) -> Columns {
        let mut columns: Vec<_> = self.table.columns.iter().cloned().collect();
        if merges {
            columns.push(types::Column::new(MERGE_ACTION, Type::Text, true));
        }
        Columns::new(columns)
    }
}

/// A source of rows that are sent, and how many columns it has.
fn sent(schema: &SchemaRef) -> Result<(RowsFrom, usize)> {
    let types = schema.fields().iter().map(|f| substrait(f)).collect::<Result<Vec<_>, _>>()?;
    let width = types.len();
    Ok((RowsFrom::Sent(types), width))
}

/// `write` over the rows of `source`, which has `source_width` columns. It answers with `width`.
fn root(mut write: Written, (source, source_width): (RowsFrom, usize), width: usize) -> Root {
    write.source_width = source_width;
    Root { does: Operation::Write(Box::new(write), source), width }
}

/// Those an UPDATE, DELETE or MERGE has.
fn expressions(write: &Write) -> Vec<&Expr> {
    let mut all: Vec<&Expr> = write.condition.iter().collect();
    match &write.action {
        Action::Insert(_) | Action::Delete => {}
        Action::Update(set) => all.extend(set.iter().map(|(_, value)| value)),
        Action::Merge(whens) => {
            for when in whens {
                all.extend(&when.condition);
                if let Then::Insert(set) | Then::Update(set) = &when.then {
                    all.extend(set.iter().map(|(_, value)| value));
                }
            }
        }
    }
    all
}

/// `rows` as `columns`, by place.
fn fitted(rows: &Rows, columns: &Columns) -> Result<Rows> {
    let batches = rows.batches.iter().map(|batch| served(batch, columns)).collect::<Result<_>>()?;
    Ok(Rows { schema: Arc::clone(columns.arrow()), batches, kept: rows.kept.clone() })
}

/// An error if it takes a column an INSERT leaves out to tell whether `policy` holds: only the remote knows its default.
fn require_policy_columns_given(table: &TableInfo, policy: Option<&Expr>, given: &[String]) -> Result<()> {
    let unknown = policy.into_iter().flat_map(Expr::column_refs).find(|c| !given.contains(&c.name));
    match unknown {
        Some(column) => refuse(format!(
            "an INSERT into {}.{} must give {}, which its grant is about: its default is the remote's",
            table.schema, table.name, column.name
        )),
        None => Ok(()),
    }
}

impl N6kDatabase {
    pub(crate) async fn write(&self, transaction: Arc<Transaction>, write: Write) -> Result<Output> {
        let name = TableReference::partial(write.schema.as_str(), write.table.as_str());
        let (table, columns) = self.table_and_columns(&name)?;
        let target = Target { table: &table, columns };
        if let Action::Insert(given) = &write.action {
            let given = given.clone();
            return self.insert(&transaction, &target, write, given).await;
        }
        let (inserts, updates, deletes) = match &write.action {
            Action::Merge(whens) => {
                let does = |test: fn(&Then) -> bool| whens.iter().any(|w| test(&w.then));
                (
                    does(|t| matches!(t, Then::Insert(_))),
                    does(|t| matches!(t, Then::Update(_))),
                    does(|t| matches!(t, Then::Delete)),
                )
            }
            action => (false, matches!(action, Action::Update(_)), matches!(action, Action::Delete)),
        };
        let policies = [
            Some(&write.select),
            updates.then_some(&write.update),
            deletes.then_some(&write.delete),
            updates.then_some(&write.update_check),
            inserts.then_some(&write.insert_check),
        ];
        let free = policies.into_iter().flatten().all(|grant| grant.filter().is_none());
        if free
            && !(write.more || write.continues)
            && !(write.returning && target.casts())
            && let Ok((slice, merges)) = self.pushed_down(&target, &write)
        {
            return self.run(&transaction, &target, slice, write.returning.then_some(merges)).await;
        }
        self.write_computed_here(&transaction, &target, write).await
    }

    async fn rows(&self, transaction: &Arc<Transaction>, source: Source) -> Result<Rows> {
        match source {
            Source::Rows(rows) => Ok(rows),
            Source::Plan(plan) => {
                let schema = Arc::new(plan.schema().as_arrow().clone());
                let (batches, kept) = collected(self.read(Arc::clone(transaction), plan).await?).await?;
                Ok(Rows::new(schema, batches, kept))
            }
        }
    }

    async fn insert(
        &self,
        transaction: &Arc<Transaction>,
        target: &Target<'_>,
        write: Write,
        given: Vec<String>,
    ) -> Result<Output> {
        let table = target.table;
        let shown = if write.returning { write.select.filter() } else { None };
        require_policy_columns_given(table, write.insert_check.filter(), &given)?;
        require_policy_columns_given(table, shown, &given)?;
        // What it returns is then worked out here, from what it is given.
        let part = write.more || write.continues;
        let here = write.returning && (target.casts() || part);
        if here && given.len() < target.columns.len() {
            return refuse(format!("RETURNING from {} needs an INSERT that gives every column a value", write.name()));
        }
        let checked = write.insert_check.filter().is_some() || shown.is_some() || here || part;
        let mut written = target.write(Verb::Insert);
        written.set_columns = given.clone();
        let width = if write.returning && !here { target.add_returning(&mut written, false) } else { 1 };
        let source = match write.source {
            Some(Source::Plan(plan)) if !checked => {
                let mut writer = Writer::new(&self.columns, &self.calls, self.escapes, self.granted);
                let written_source = writer.served_relation(&plan);
                let fenced = !writer.unfenced || refuse_if_errors_could_reveal_hidden_rows(&plan, &[]).is_ok();
                let relation = if fenced { Some(written_source?) } else { None };
                // An INSERT's source has a column for each it sets, and no more.
                if let Some(relation) = relation.filter(|r| r.width == given.len()) {
                    let source = (RowsFrom::Relation(relation.json), relation.width);
                    let plan = writer.statement(vec![root(written, source, width)])?;
                    return self
                        .run(transaction, target, Ready { plan, rows: vec![None] }, write.returning.then_some(false))
                        .await;
                }
                Some(Source::Plan(plan))
            }
            source => source,
        };
        let Some(source) = source else {
            if part {
                return refuse("a row of defaults in a statement of several writes".to_owned());
            }
            let plan = Writer::new(&self.columns, &self.calls, self.escapes, self.granted).statement(vec![root(
                written,
                (RowsFrom::Nowhere, 0),
                width,
            )])?;
            return self
                .run(transaction, target, Ready { plan, rows: vec![None] }, write.returning.then_some(false))
                .await;
        };
        let columns = given.iter().map(|c| {
            let column = table.columns.get(c).cloned();
            column.ok_or_else(|| DataFusionError::Plan(format!("{}.{} has no column {c:?}", table.schema, table.name)))
        });
        let columns = Columns::new(columns.collect::<Result<_>>()?);
        let rows = fitted(&self.rows(transaction, source).await?, &columns)?;
        let new = Changes { inserts: rows.batches.clone(), ..Changes::default() };
        new.check(&Policies {
            schema: &write.schema,
            table: &write.table,
            insert: write.insert_check.filter(),
            update: None,
            shown,
        })?;
        let given_rows = rows.clone();
        if part {
            let count = rows.count();
            let slice = Slice { verb: Verb::Insert, rows, keys: Vec::new(), set: given };
            let written = self.hold_or_send_slices(transaction, target, vec![slice], count, write.more).await?;
            if !write.returning {
                return Ok(Output::Count(written));
            }
            ensure_all_written(written, count)?;
        } else {
            let count = rows.count();
            let root = root(written, sent(&rows.schema)?, width);
            let plan = Writer::new(&self.columns, &self.calls, self.escapes, self.granted).statement(vec![root])?;
            let ready = Ready { plan, rows: vec![Some(rows)] };
            if !here {
                return self.run(transaction, target, ready, write.returning.then_some(false)).await;
            }
            let Output::Count(written) = self.run(transaction, target, ready, None).await? else {
                return Err(DataFusionError::Internal("rows in place of a count".to_owned()));
            };
            ensure_all_written(written, count)?;
        }
        let places =
            target.columns.iter().map(|c| given_rows.schema.index_of(&c.name)).collect::<Result<Vec<_>, _>>()?;
        let batches = given_rows.batches.iter().map(|b| b.project(&places)).collect::<Result<_, _>>()?;
        Ok(output(Rows { schema: Arc::clone(table.columns.arrow()), batches, kept: given_rows.kept }))
    }

    /// An UPDATE, DELETE or MERGE for the remote to work out, and whether it answers as a MERGE.
    fn pushed_down(&self, target: &Target<'_>, write: &Write) -> Result<(Ready, bool)> {
        let mut writer = Writer::new(&self.columns, &self.calls, self.escapes, self.granted);
        let (source, fields, rows) = match &write.source {
            None => ((RowsFrom::Nowhere, 0), None, None),
            Some(Source::Plan(plan)) => {
                refuse_if_errors_could_reveal_hidden_rows(plan, &expressions(write))?;
                let relation = writer.served_relation(plan)?;
                let fields = plan.schema().as_arrow().clone();
                if relation.width != fields.fields().len() {
                    return refuse("a source of no columns".to_owned());
                }
                ((RowsFrom::Relation(relation.json), relation.width), Some(Arc::new(fields)), None)
            }
            Some(Source::Rows(rows)) => (sent(&rows.schema)?, Some(Arc::clone(&rows.schema)), Some(rows.clone())),
        };
        let mut scope = Expressions::new(target, fields.as_ref())?;
        let mut written = target.write(match write.action {
            Action::Update(_) => Verb::Update,
            Action::Delete => Verb::Delete,
            Action::Insert(_) | Action::Merge(_) => Verb::Insert,
        });
        if let Some(condition) = &write.condition {
            written.condition = Some(scope.write(&mut writer, condition)?);
        }
        let merges = matches!(write.action, Action::Merge(_));
        match &write.action {
            Action::Insert(_) | Action::Delete => {}
            Action::Update(set) => {
                (written.set_columns, written.values) = scope.set(&mut writer, set)?;
            }
            Action::Merge(whens) => {
                written.merge = true;
                if write.condition.is_none() {
                    written.condition = Some(json!({ "literal": { "boolean": true } }));
                }
                written.actions = whens.iter().map(|when| scope.when(&mut writer, when)).collect::<Result<_>>()?;
            }
        }
        if scope.row_ids {
            written.target_columns.push(ROW_ID.to_owned());
        }
        let width = if write.returning { target.add_returning(&mut written, merges) } else { 1 };
        let plan = writer.statement(vec![root(written, source, width)])?;
        Ok((Ready { plan, rows: vec![rows] }, merges))
    }

    /// Reads the rows the client may see, works out here what becomes of them, and sends that.
    async fn write_computed_here(
        &self,
        transaction: &Arc<Transaction>,
        target: &Target<'_>,
        write: Write,
    ) -> Result<Output> {
        let (table, name) = (target.table, write.name());
        let merges = matches!(write.action, Action::Merge(_));
        let whens = match write.action {
            Action::Update(set) => vec![When { matched: Matched::Both, condition: None, then: Then::Update(set) }],
            Action::Delete => vec![When { matched: Matched::Both, condition: None, then: Then::Delete }],
            Action::Merge(whens) => whens,
            Action::Insert(_) => return Err(DataFusionError::Internal("an INSERT is not worked out".to_owned())),
        };
        let shown = if write.returning { write.select.filter() } else { None };
        let mut sets = BTreeSet::new();
        for when in &whens {
            match &when.then {
                Then::Update(set) => sets.extend(set.iter().map(|(column, _)| column.clone())),
                Then::Insert(set) => {
                    let given: Vec<String> = set.iter().map(|(column, _)| column.clone()).collect();
                    require_policy_columns_given(table, write.insert_check.filter(), &given)?;
                    require_policy_columns_given(table, shown, &given)?;
                    if write.returning && given.len() < target.columns.len() {
                        return refuse(format!(
                            "RETURNING from {name} needs an INSERT that gives every column a value"
                        ));
                    }
                }
                Then::Delete | Then::Nothing => {}
            }
        }
        let keys = if table.row_ids { vec![ROW_ID.to_owned()] } else { table.primary_keys.clone() };
        if keys.is_empty() {
            return refuse(format!("{name} has neither row ids nor a primary key to write its rows by"));
        }
        if sets.iter().any(|column| keys.contains(column)) {
            return refuse(format!("n6k-fusion does not serve an UPDATE of the primary key of {name} yet"));
        }

        let source = match write.source {
            Some(source) => Some(self.rows(transaction, source).await?),
            None => None,
        };
        let readable = table.readable();
        let names: Vec<String> = readable.fields().iter().map(|f| f.name().clone()).collect();
        let (written, schema, here) = self.rows_statement(
            &TableReference::partial(write.schema.as_str(), write.table.as_str()),
            names,
            write.select.filter(),
        )?;
        let rows = crate::answer(Arc::clone(transaction).read(written).await?, &schema)?;
        let check = here.map(|v| condition(&v, &schema)).transpose()?;
        let mut kept = RowReservation::default();
        let mut batches: Vec<RecordBatch> = Vec::new();
        let mut rows = rows;
        while let Some(mut batch) = rows.try_next().await? {
            if let Some(check) = &check {
                let keeps = check.evaluate(&batch)?.into_array(batch.num_rows())?;
                batch = filter_record_batch(&batch, keeps.as_boolean())?;
            }
            kept.add(&batch)?;
            batches.push(batch);
        }
        let old = concat_batches(&readable, &batches)?;
        kept.add(&old)?;
        drop(batches);
        kept.recount([&old])?;

        let grants = (write.update.filter(), write.delete.filter());
        let changes = Changes::of(&old, source.as_ref(), write.condition, &whens, merges, grants).await?;
        changes.check(&Policies {
            schema: &write.schema,
            table: &write.table,
            insert: write.insert_check.filter(),
            update: write.update_check.filter(),
            shown,
        })?;
        for batch in [&changes.inserts, &changes.updates, &changes.deletes].into_iter().flatten() {
            kept.add(batch)?;
        }
        let kept = Arc::new(kept);
        let count = changes.count();
        let slices = slices(target, &changes, &keys, &sets, &kept)?;
        let written = self.hold_or_send_slices(transaction, target, slices, count, write.more).await?;
        if written != count {
            if write.returning {
                ensure_all_written(written, count)?;
            }
            return Ok(Output::Count(written));
        }
        if write.returning {
            let rows =
                changes.with_first_columns(target.columns.len())?.returned(table.columns.arrow(), merges, &[kept])?;
            return Ok(output(rows));
        }
        Ok(Output::Count(count))
    }

    /// Sends `slices`, with those held before them, as one statement; or, where there are `more` to come, holds them. How
    /// many of their `count` rows were written.
    async fn hold_or_send_slices(
        &self,
        transaction: &Arc<Transaction>,
        target: &Target<'_>,
        slices: Vec<Slice>,
        count: usize,
        more: bool,
    ) -> Result<usize> {
        let mut all = std::mem::take(&mut *transaction.parts.lock().expect("parts lock poisoned"));
        let before: usize = all.iter().map(|slice| slice.rows.count()).sum();
        all.extend(slices);
        if more {
            *transaction.parts.lock().expect("parts lock poisoned") = all;
            return Ok(count);
        }
        if all.is_empty() {
            return Ok(0);
        }
        // Rows leave before others take their place.
        all.sort_by_key(|slice| match slice.verb {
            Verb::Delete => 0,
            Verb::Update => 1,
            _ => 2,
        });
        let mut writer = Writer::new(&self.columns, &self.calls, self.escapes, self.granted);
        let roots = all.iter().map(|slice| slice.written(target, &mut writer)).collect::<Result<_>>()?;
        let ready =
            Ready { plan: writer.statement(roots)?, rows: all.into_iter().map(|slice| Some(slice.rows)).collect() };
        match self.run(transaction, target, ready, None).await? {
            Output::Count(written) if written == before + count => Ok(count),
            // What was said of those before cannot be taken back.
            Output::Count(written) if before > 0 => ensure_all_written(written, before + count).map(|()| count),
            Output::Count(written) => Ok(written),
            Output::Rows(_) => Err(DataFusionError::Internal("rows in place of a count".to_owned())),
        }
    }

    /// Runs a write: how many rows it wrote, or, for one that `returns` them, those. `true` is of a MERGE.
    async fn run(
        &self,
        transaction: &Arc<Transaction>,
        target: &Target<'_>,
        ready: Ready,
        returns: Option<bool>,
    ) -> Result<Output> {
        let mut link = transaction.lock_link_for_write().await?;
        link.start(&ready.plan, false)?;
        let mut count = 0;
        let mut batches = Vec::new();
        let mut kept = RowReservation::default();
        let columns = target.answer_columns(returns == Some(true));
        for (slice, rows) in (0..).zip(&ready.rows) {
            // The remote takes a slice's rows only once it has answered the one before.
            if let Some(rows) = rows {
                link.send(slice, rows).await?;
            }
            while let Some(answer) = link.next(slice).await? {
                for batch in answer {
                    if returns.is_some() {
                        let batch = served(&batch, &columns)?;
                        kept.add(&batch)?;
                        batches.push(batch);
                    } else {
                        let [counts] = batch.columns() else {
                            return Err(RemoteError::unexpected("a count that is not one column").into());
                        };
                        let counts = cast(counts, &DataType::Int64)?;
                        if counts.null_count() > 0 {
                            return Err(RemoteError::unexpected("a count that is null").into());
                        }
                        count += counts.as_primitive::<Int64Type>().values().iter().sum::<i64>();
                    }
                }
            }
        }
        link.discard_rest().await?;
        Ok(match returns {
            Some(_) => output(Rows::new(Arc::clone(columns.arrow()), batches, kept)),
            None => Output::Count(
                usize::try_from(count).map_err(|_| RemoteError::unexpected(format!("{count} rows written")))?,
            ),
        })
    }
}

fn ensure_all_written(written: usize, of: usize) -> Result<()> {
    if written != of {
        return Err(RemoteError::unexpected(format!("{written} rows written of {of}")).into());
    }
    Ok(())
}

/// A statement that writes, and the rows each of its slices is sent.
struct Ready {
    plan: Statement,
    rows: Vec<Option<Rows>>,
}

async fn collected(mut rows: SendableRecordBatchStream) -> Result<(Vec<RecordBatch>, RowReservation)> {
    let (mut batches, mut kept) = (Vec::new(), RowReservation::default());
    while let Some(batch) = rows.try_next().await? {
        kept.add(&batch)?;
        batches.push(batch);
    }
    Ok((batches, kept))
}

impl Slice {
    fn written(&self, target: &Target<'_>, writer: &mut Writer) -> Result<Root> {
        let mut written = target.write(self.verb);
        written.set_columns = self.set.clone();
        if self.verb != Verb::Insert {
            let row_ids = target.table.row_ids;
            if row_ids {
                written.target_columns.push(ROW_ID.to_owned());
            }
            let source = target.columns.len() + usize::from(row_ids);
            let readable = target.table.readable();
            let pairs = self.keys.iter().enumerate().map(|(i, key)| {
                let place = readable.index_of(key)?;
                writer.call(
                    "equal",
                    &Field::new("", DataType::Boolean, true),
                    vec![field_as(place, target.columns.get(place)), field(source + i)],
                )
            });
            let pairs = pairs.collect::<Result<Vec<_>>>()?;
            written.condition = Some(writer.all_of(pairs)?);
            written.values = (0..self.set.len()).map(|i| field(source + self.keys.len() + i)).collect();
        }
        Ok(root(written, sent(&self.rows.schema)?, 1))
    }
}

/// Changes as writes: of the rows found by `keys`, and of new ones.
fn slices(
    target: &Target<'_>,
    changes: &Changes,
    keys: &[String],
    sets: &BTreeSet<String>,
    kept: &Arc<RowReservation>,
) -> Result<Vec<Slice>> {
    let readable = target.table.readable();
    let slice = |verb: Verb, batches: &[RecordBatch], keys: &[String], set: Vec<String>| -> Result<Option<Slice>> {
        let places = keys.iter().chain(&set).map(|c| readable.index_of(c)).collect::<Result<Vec<_>, _>>()?;
        let batches =
            batches.iter().filter(|b| b.num_rows() > 0).map(|b| b.project(&places)).collect::<Result<Vec<_>, _>>()?;
        let rows = Rows { schema: Arc::new(readable.project(&places)?), batches, kept: vec![Arc::clone(kept)] };
        Ok((rows.count() > 0).then(|| Slice { verb, rows, keys: keys.to_vec(), set }))
    };
    let gone = slice(Verb::Delete, &changes.deletes, keys, Vec::new())?;
    let set = slice(Verb::Update, &changes.updates, keys, sets.iter().cloned().collect())?;
    let new = changes.inserts.iter().zip(&changes.given);
    let new = new.map(|(batch, given)| slice(Verb::Insert, std::slice::from_ref(batch), &[], given.clone()));
    let new = new.collect::<Result<Vec<_>>>()?;
    Ok(gone.into_iter().chain(set).chain(new.into_iter().flatten()).collect())
}

/// A write's expressions: over the columns of its table, then its source's.
struct Expressions<'a> {
    columns: &'a [Column],
    schema: Arc<DFSchema>,
    /// Whether one names a row's `ROW_ID`, which is then a column of the table's, the last.
    row_ids: bool,
}

impl<'a> Expressions<'a> {
    fn new(target: &Target<'a>, source: Option<&SchemaRef>) -> Result<Self> {
        let mut schema = DFSchema::try_from_qualified_schema(TARGET, &target.table.readable())?;
        if let Some(source) = source {
            let fields = source.fields().iter().enumerate();
            let fields = fields.map(|(i, f)| f.as_ref().clone().with_name(format!("c{i}"))).collect::<Vec<_>>();
            schema = schema.join(&DFSchema::try_from_qualified_schema(SOURCE, &Schema::new(fields))?)?;
        }
        // The same places whether one is named or not.
        Ok(Self { columns: target.columns, schema: Arc::new(schema), row_ids: target.table.row_ids })
    }

    fn write(&mut self, writer: &mut Writer, expr: &Expr) -> Result<Json> {
        let expr = coerced(expr.clone(), &self.schema)?;
        let place = |column: &Named| {
            let place = self.schema.index_of_column(column)?;
            Ok(field_as(place, self.columns.get(place)))
        };
        writer.expression(&expr, &Scope { place: Some(&place), schema: &self.schema })
    }

    fn set(&mut self, writer: &mut Writer, set: &[(String, Expr)]) -> Result<(Vec<String>, Vec<Json>)> {
        let columns = set.iter().map(|(column, _)| column.clone()).collect();
        let values = set.iter().map(|(_, value)| self.write(writer, value)).collect::<Result<Vec<_>>>()?;
        Ok((columns, values))
    }

    fn when(&mut self, writer: &mut Writer, when: &When) -> Result<Clause<Json>> {
        let matched = match when.matched {
            Matched::Both => ClauseWhen::Matched,
            Matched::SourceOnly => ClauseWhen::NotMatchedByTarget,
            Matched::TargetOnly => ClauseWhen::NotMatchedBySource,
        };
        let (then, (columns, values)) = match &when.then {
            Then::Insert(set) => (ClauseThen::Insert, self.set(writer, set)?),
            Then::Update(set) => (ClauseThen::Update, self.set(writer, set)?),
            Then::Delete => (ClauseThen::Delete, Default::default()),
            Then::Nothing => (ClauseThen::Nothing, Default::default()),
        };
        let condition = when.condition.as_ref().map(|c| self.write(writer, c)).transpose()?;
        Ok(Clause { when: matched, then, condition, columns, values })
    }
}
