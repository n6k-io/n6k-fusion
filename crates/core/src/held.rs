//! Databases without transactions, as those of Python tables: all they can do is scan, and take changes. What else a
//! plan asks is worked out here, and what it writes is held until COMMIT.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch, StringArray, UInt32Array, new_null_array,
};
use datafusion::arrow::compute::{concat_batches, filter_record_batch, take_record_batch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, UInt32Type};
use datafusion::arrow::record_batch::RecordBatchOptions;
use datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
use datafusion::catalog::memory::MemTable;
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{DFSchema, JoinType};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::logical_expr::utils::split_conjunction_owned;
use datafusion::logical_expr::{Expr, LogicalPlan, TableScan, lit};
use datafusion::optimizer::Optimizer;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::SessionContext;
use futures::StreamExt;

use crate::checked::{Checked, checked};
use crate::context::blocking;
use crate::database::{Commits, Database, Deleter, Inserter, Merger, Rpc, TableInfo, Updater};
use crate::error::{ErrorKind, ProviderError};
use crate::memory::{self, Kept};
use crate::split;
use crate::transaction::Transaction;
use crate::visible::typed;
use crate::write::{
    Action, MERGE_ACTION, Matched, Output, Plan, ROW_ID, Rows, SOURCE, Source, TARGET, Then, When, Write, fitted,
};

/// What a `Store` reads.
pub struct Scan {
    pub batches: Vec<RecordBatch>,
    /// The store holds them for all clients: they count against none.
    pub shared: bool,
}

impl From<Vec<RecordBatch>> for Scan {
    fn from(batches: Vec<RecordBatch>) -> Self {
        Self { batches, shared: false }
    }
}

#[async_trait]
pub trait Store: Send + Sync + 'static {
    /// Their `verbs` are those the store has an `Inserter`, `Updater` and `Deleter` for, and `select`.
    fn tables(&self) -> Vec<TableInfo>;

    /// `columns` of a table's rows, in that order. `filters` may be used to read less: every row is filtered again.
    async fn scan(&self, schema: &str, table: &str, columns: &[String], filters: &[Expr]) -> Result<Scan>;

    fn inserter(&self, _schema: &str, _table: &str) -> Option<Arc<dyn Inserter>> {
        None
    }

    fn updater(&self, _schema: &str, _table: &str) -> Option<Arc<dyn Updater>> {
        None
    }

    fn deleter(&self, _schema: &str, _table: &str) -> Option<Arc<dyn Deleter>> {
        None
    }

    /// For statements that change rows in more than one way.
    fn merger(&self, _schema: &str, _table: &str) -> Option<Arc<dyn Merger>> {
        None
    }

    fn rpcs(&self) -> Vec<(String, String, Arc<Rpc>)> {
        Vec::new()
    }

    fn has_function(&self, _name: &str, _args: &[String]) -> bool {
        false
    }
}

/// What one statement changes, until COMMIT hands it to the table's hook.
struct Statement {
    table: TableInfo,
    hooks: Hooks,
    changes: Changes,
    /// The columns its updates set.
    sets: BTreeSet<String>,
    inserts: bool,
    updates: bool,
    deletes: bool,
    kept: Vec<Arc<Kept>>,
}

#[derive(Clone)]
struct Hooks {
    inserter: Option<Arc<dyn Inserter>>,
    updater: Option<Arc<dyn Updater>>,
    deleter: Option<Arc<dyn Deleter>>,
    merger: Option<Arc<dyn Merger>>,
}

impl Statement {
    fn mixes(&self) -> bool {
        usize::from(self.inserts) + usize::from(self.updates) + usize::from(self.deletes) > 1
    }

    /// Calls the one hook that takes all of it; blocking.
    fn apply(self) -> Result<(), String> {
        let (mixes, count) = (self.mixes(), self.changes.count());
        let Self { table, hooks, changes, sets, inserts, updates, deletes, kept } = self;
        let schema = &table.arrow_schema;
        let all: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        let columns: Vec<String> = all.iter().filter(|c| sets.contains(*c)).cloned().collect();
        let keys = &table.primary_keys;
        let part = |batches: &[RecordBatch], columns: &[String]| -> Result<Rows> {
            let at = columns.iter().map(|c| schema.index_of(c)).collect::<Result<Vec<_>, _>>()?;
            let batches = batches.iter().map(|b| b.project(&at)).collect::<Result<_, _>>()?;
            Ok(Rows { schema: Arc::new(schema.project(&at)?), batches, kept: kept.clone() })
        };
        let set: Vec<String> = keys.iter().chain(&columns).cloned().collect();
        let parts =
            || Ok((part(&changes.inserts, &all)?, part(&changes.updates, &set)?, part(&changes.deletes, keys)?));
        let (new, set, gone) = parts().map_err(|e: DataFusionError| e.to_string())?;
        let (what, done) = match hooks {
            Hooks { merger: Some(hook), .. } if mixes && count > 0 => {
                ("merge into", hook.merge(new, set, columns, gone))
            }
            // Called for no rows too.
            Hooks { inserter: Some(hook), .. } if inserts && !mixes => {
                ("insert into", hook.insert(new.schema, new.batches))
            }
            _ if count == 0 => return Ok(()),
            Hooks { updater: Some(hook), .. } if updates && !mixes => {
                ("update of", hook.update(set.schema, set.batches, columns))
            }
            Hooks { deleter: Some(hook), .. } if deletes && !mixes => {
                ("delete from", hook.delete(gone.schema, gone.batches))
            }
            _ => ("write to", Err("it has no hook for this".to_owned())),
        };
        done.map_err(|e| format!("{what} {}.{}: {e}", table.schema, table.name))
    }
}

#[derive(Default)]
struct Held {
    statements: Mutex<Vec<Statement>>,
    /// The `ROW_ID` given to each row of a table so far, by its primary key.
    row_ids: Mutex<HashMap<String, HashMap<OwnedRow, i64>>>,
    row_ids_kept: Mutex<Vec<MemoryReservation>>,
}

/// Beside a row's key, in the map that gives its `ROW_ID`.
const ROW_ID_BYTES: usize = 96;

impl Held {
    /// The `ROW_ID`s of rows with these primary keys.
    fn row_ids(&self, table: &str, keys: &RecordBatch) -> Result<ArrayRef> {
        let fields = keys.columns().iter().map(|c| SortField::new(c.data_type().clone())).collect();
        let rows = RowConverter::new(fields)?.convert_columns(keys.columns())?;
        let mut tables = self.row_ids.lock().expect("row ids lock poisoned");
        let ids = tables.entry(table.to_owned()).or_default();
        let new = rows.iter().filter(|row| !ids.contains_key(&row.owned()));
        let bytes = new.map(|row| row.data().len() + ROW_ID_BYTES).sum();
        let held = memory::reservation("row ids");
        held.try_grow(bytes)?;
        self.row_ids_kept.lock().expect("row ids lock poisoned").push(held);
        let given = rows.iter().map(|row| {
            let next = ids.len() as i64;
            *ids.entry(row.owned()).or_insert(next)
        });
        Ok(Arc::new(given.collect::<Int64Array>()))
    }
}

#[async_trait]
impl Transaction for Held {
    async fn commit(&self) -> Result<()> {
        let statements = std::mem::take(&mut *self.statements.lock().expect("held lock poisoned"));
        for statement in statements {
            blocking(move || statement.apply())
                .await
                .map_err(|e| DataFusionError::Execution(e.to_string()))?
                .map_err(|e| ProviderError::of(ErrorKind::Other, e))?;
        }
        Ok(())
    }
}

#[async_trait]
impl<S: Store> Database for S {
    fn tables(&self) -> Vec<TableInfo> {
        Store::tables(self)
    }

    fn can_run(&self, read: &LogicalPlan) -> bool {
        scan_of(read).is_some()
    }

    fn commits(&self) -> Commits {
        Commits::Alone
    }

    async fn begin(&self, _single_read: bool) -> Result<Arc<dyn Transaction>> {
        Ok(Arc::new(Held::default()))
    }

    async fn execute(&self, transaction: Arc<dyn Transaction>, plan: Plan) -> Result<Output> {
        let transaction: Arc<dyn std::any::Any + Send + Sync> = transaction;
        let held = transaction.downcast::<Held>();
        let held = held.map_err(|_| DataFusionError::Internal("another database's transaction".to_owned()))?;
        match plan {
            Plan::Read(plan) => {
                let schema = Arc::new(plan.schema().as_arrow().clone());
                let (batches, kept) = read(self, &held, &plan).await?;
                Ok(output(Rows::new(schema, batches, kept)))
            }
            Plan::Write(write) => self::write(self, &held, *write).await,
        }
    }

    fn rpcs(&self) -> Vec<(String, String, Arc<Rpc>)> {
        Store::rpcs(self)
    }

    fn has_function(&self, name: &str, args: &[String]) -> bool {
        Store::has_function(self, name, args)
    }
}

pub fn output(rows: Rows) -> Output {
    let kept = rows.kept;
    let batches = futures::stream::iter(rows.batches).map(move |batch| {
        let _ = &kept;
        Ok(batch)
    });
    Output::Rows(Box::pin(RecordBatchStreamAdapter::new(rows.schema, batches)))
}

/// A scan, and what it is to keep: first the rows a client may see, then those it asks for.
pub struct Scanned<'a> {
    pub scan: &'a TableScan,
    pub visible: Option<&'a Expr>,
    /// Beside the scan's own filters.
    pub predicate: Option<&'a Expr>,
}

/// A scan, or a filter on one.
pub fn scan_of(plan: &LogicalPlan) -> Option<Scanned<'_>> {
    if let Some((scan, visible)) = split::scan(plan) {
        return Some(Scanned { scan, visible, predicate: None });
    }
    let LogicalPlan::Filter(filter) = plan else {
        return None;
    };
    let (scan, visible) = split::scan(&filter.input)?;
    let subquery = |e: &Expr| {
        Ok(matches!(
            e,
            Expr::ScalarSubquery(_)
                | Expr::InSubquery(_)
                | Expr::Exists(_)
                | Expr::SetComparison(_)
                | Expr::OuterReferenceColumn(..)
        ))
    };
    let plain = !filter.predicate.exists(subquery).unwrap_or(true);
    plain.then_some(Scanned { scan, visible, predicate: Some(&filter.predicate) })
}

async fn read<S: Store>(store: &S, held: &Held, plan: &LogicalPlan) -> Result<(Vec<RecordBatch>, Kept)> {
    let Scanned { scan, visible, predicate } =
        scan_of(plan).ok_or_else(|| DataFusionError::NotImplemented(format!("a {} node", plan.display())))?;
    let schema = scan.table_name.schema().unwrap_or_default();
    let table = info(store, schema, scan.table_name.table())?;
    let wanted: Vec<String> = scan.projected_schema.fields().iter().map(|f| f.name().clone()).collect();
    let mut hints: Vec<Expr> = predicate.cloned().map(split_conjunction_owned).unwrap_or_default();
    hints.extend(scan.filters.iter().cloned());
    let (batches, mut counted) = visible_rows(store, held, &table, &wanted, visible, hints).await?;
    let context = SessionContext::new();
    let checks = predicate.into_iter().chain(&scan.filters).cloned();
    let checks = checks.map(|e| checked(e, &scan.projected_schema).map(|e| e.data));
    let checks =
        checks.map(|e| context.create_physical_expr(e?, &scan.projected_schema)).collect::<Result<Vec<_>>>()?;
    let mut left = scan.fetch.unwrap_or(usize::MAX);
    let mut skip = scan.skip.unwrap_or(0);
    let mut kept = Vec::new();
    for mut batch in batches {
        for check in &checks {
            let keeps = check.evaluate(&batch)?.into_array(batch.num_rows())?;
            batch = filter_record_batch(&batch, condition(&keeps)?)?;
        }
        let skipped = skip.min(batch.num_rows());
        skip -= skipped;
        let batch = batch.slice(skipped, left.min(batch.num_rows() - skipped));
        left -= batch.num_rows();
        counted.add(&batch)?;
        kept.push(batch);
    }
    counted.only(&kept)?;
    Ok((kept, counted))
}

fn info<S: Store>(store: &S, schema: &str, table: &str) -> Result<TableInfo> {
    let found = Store::tables(store).into_iter().find(|t| t.schema == schema && t.name == table);
    found.ok_or_else(|| DataFusionError::Plan(format!("no table {schema}.{table}")))
}

fn condition(values: &ArrayRef) -> Result<&BooleanArray> {
    values.as_any().downcast_ref().ok_or_else(|| DataFusionError::Plan("a filter is not a condition".to_owned()))
}

/// Whether a `Store`'s table can have `row_ids`: its rows are told apart by key, and no column has the name.
pub fn numbers_rows(primary_keys: &[String], schema: &SchemaRef) -> bool {
    !primary_keys.is_empty() && !schema.fields().iter().any(|f| f.name().eq_ignore_ascii_case(ROW_ID))
}

fn is_row_id(table: &TableInfo, column: &str) -> bool {
    table.row_ids && column == ROW_ID
}

fn row_ids(held: &Held, table: &TableInfo, rows: &RecordBatch) -> Result<ArrayRef> {
    let schema = rows.schema();
    let keys = table.primary_keys.iter().map(|k| schema.index_of(k)).collect::<Result<Vec<_>, _>>()?;
    held.row_ids(&format!("{}.{}", table.schema, table.name), &rows.project(&keys)?)
}

/// `wanted` of the rows that meet `visible`.
async fn visible_rows<S: Store>(
    store: &S,
    held: &Held,
    table: &TableInfo,
    wanted: &[String],
    visible: Option<&Expr>,
    hints: Vec<Expr>,
) -> Result<(Vec<RecordBatch>, Kept)> {
    let all = &table.arrow_schema;
    let mut columns: Vec<String> = wanted.iter().filter(|c| !is_row_id(table, c)).cloned().collect();
    let numbered = columns.len() < wanted.len();
    if numbered {
        let keys = table.primary_keys.iter().filter(|k| !wanted.contains(k));
        columns.extend(keys.cloned());
    }
    let visible = visible.map(|v| typed(v, all)).transpose()?;
    let mut filters = Vec::new();
    if let Some(visible) = &visible {
        for column in visible.column_refs() {
            if !columns.contains(&column.name) {
                columns.push(column.name.clone());
            }
        }
        filters.extend(split_conjunction_owned(visible.clone()));
    }
    filters.extend(hints.into_iter().filter(|h| h.column_refs().iter().all(|c| !is_row_id(table, &c.name))));
    // A scan that needs no columns (`count(*)`) still needs the row count.
    if columns.is_empty() {
        columns.extend(all.fields().first().map(|f| f.name().clone()));
    }
    let Scan { batches, shared } = store.scan(&table.schema, &table.name, &columns, &filters).await?;
    let mut kept = if shared { Kept::sharing(batches.clone()) } else { Kept::of(&batches)? };
    let fields = columns.iter().map(|c| all.field_with_name(c).cloned()).collect::<Result<Vec<_>, _>>()?;
    let schema = Arc::new(Schema::new(fields));
    let check = visible
        .map(|v| SessionContext::new().create_physical_expr(v, &DFSchema::try_from(schema.as_ref().clone())?))
        .transpose()?;
    let answer = Arc::new(Schema::new(
        wanted.iter().map(|c| table.readable().field_with_name(c).cloned()).collect::<Result<Vec<_>, _>>()?,
    ));
    let shown = batches
        .into_iter()
        .map(|batch| {
            let mut batch = RecordBatch::try_new(Arc::clone(&schema), batch.columns().to_vec())?;
            if let Some(check) = &check {
                let keeps = check.evaluate(&batch)?.into_array(batch.num_rows())?;
                batch = filter_record_batch(&batch, condition(&keeps)?)?;
            }
            let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
            let ids = numbered.then(|| row_ids(held, table, &batch)).transpose()?;
            let columns = wanted.iter().map(|c| match &ids {
                Some(ids) if is_row_id(table, c) => Ok(Arc::clone(ids)),
                _ => Ok(Arc::clone(batch.column(schema.index_of(c)?))),
            });
            let columns = columns.collect::<Result<Vec<_>>>()?;
            let batch = RecordBatch::try_new_with_options(Arc::clone(&answer), columns, &rows)?;
            kept.add(&batch)?;
            Ok(batch)
        })
        .collect::<Result<Vec<_>>>()?;
    kept.only(&shown)?;
    Ok((shown, kept))
}

fn refuse<T>(message: String) -> Result<T> {
    Err(ProviderError::of(ErrorKind::NotImplemented, message))
}

fn takes_no<T>(name: &str, what: &str) -> Result<T> {
    Err(ProviderError::of(ErrorKind::Permission, format!("{name} does not take {what}")))
}

/// Whether every row of `batch`, of the table's schema, meets `filter`.
pub fn all_meet(batch: &RecordBatch, filter: Option<&Expr>) -> Result<bool> {
    Ok(meeting(batch, filter)?.true_count() == batch.num_rows())
}

fn meeting(batch: &RecordBatch, filter: Option<&Expr>) -> Result<BooleanArray> {
    let Some(filter) = filter else {
        return Ok(BooleanArray::from(vec![true; batch.num_rows()]));
    };
    let schema = batch.schema();
    let check = SessionContext::new()
        .create_physical_expr(typed(filter, &schema)?, &DFSchema::try_from(schema.as_ref().clone())?)?;
    let keeps = check.evaluate(batch)?.into_array(batch.num_rows())?;
    let keeps = condition(&keeps)?;
    Ok((0..keeps.len()).map(|i| Some(keeps.is_valid(i) && keeps.value(i))).collect())
}

/// Rows of the table, whole, and what becomes of them.
#[derive(Default)]
pub struct Changes {
    pub inserts: Vec<RecordBatch>,
    pub updates: Vec<RecordBatch>,
    pub deletes: Vec<RecordBatch>,
    /// The columns each of `inserts` was given; the others are null.
    pub given: Vec<Vec<String>>,
}

impl Changes {
    /// What a write that is no INSERT does to `rows` of a table: those its client may see, with their `ROW_ID` if they
    /// have one, which the changes then have too. `merges`: to change one twice is an error.
    pub async fn of(
        rows: &RecordBatch,
        source: Option<&Rows>,
        condition: Option<Expr>,
        whens: &[When],
        merges: bool,
        grants: (Option<&Expr>, Option<&Expr>),
    ) -> Result<Self> {
        Pairs::find(rows, source, condition, whens).await?.changes(rows, whens, merges, grants)
    }

    /// Without any column but the first so many.
    pub fn only(mut self, columns: usize) -> Result<Self> {
        let places: Vec<usize> = (0..columns).collect();
        for batch in [&mut self.inserts, &mut self.updates, &mut self.deletes].into_iter().flatten() {
            *batch = batch.project(&places)?;
        }
        Ok(self)
    }

    /// An error, if a new row is not what its grants say it must be, or is one its client asks back and may not see.
    pub fn check(&self, write: &Policies) -> Result<()> {
        for (batches, verb, policy) in
            [(&self.inserts, "insert", write.insert), (&self.updates, "update", write.update)]
        {
            for batch in batches {
                if !all_meet(batch, policy)? {
                    return Err(ProviderError::broken_policy(verb, write.schema, write.table));
                }
                if !all_meet(batch, write.shown)? {
                    return Err(ProviderError::hidden_returned(write.schema, write.table));
                }
            }
        }
        Ok(())
    }
}

/// What the new rows of a table must be.
pub struct Policies<'a> {
    pub schema: &'a str,
    pub table: &'a str,
    pub insert: Option<&'a Expr>,
    pub update: Option<&'a Expr>,
    /// Of a write that answers with its rows.
    pub shown: Option<&'a Expr>,
}

async fn write<S: Store>(store: &S, held: &Held, write: Write) -> Result<Output> {
    let (schema, named, name) = (write.schema.as_str(), write.table.as_str(), write.name());
    let table = info(store, schema, named)?;
    let before = if write.continues {
        let before = held.statements.lock().expect("held lock poisoned").pop();
        let before = before.filter(|before| (&before.table.schema, &before.table.name) == (&table.schema, &table.name));
        Some(before.ok_or_else(|| DataFusionError::Internal(format!("no write of {name} to continue")))?)
    } else {
        None
    };
    let mut statement = before.unwrap_or_else(|| Statement {
        hooks: Hooks {
            inserter: store.inserter(schema, named),
            updater: store.updater(schema, named),
            deleter: store.deleter(schema, named),
            merger: store.merger(schema, named),
        },
        table: table.clone(),
        changes: Changes::default(),
        sets: BTreeSet::new(),
        inserts: false,
        updates: false,
        deletes: false,
        kept: Vec::new(),
    });
    let all: Vec<String> = table.arrow_schema.fields().iter().map(|f| f.name().clone()).collect();
    let merges = matches!(write.action, Action::Merge(_));
    let mut given = None;
    let whens = match write.action {
        Action::Insert(columns) => {
            // The hook may fill in a column left out, after this has answered.
            if write.returning && columns.len() < all.len() {
                return refuse(format!("RETURNING from {name} needs an INSERT that gives every column a value"));
            }
            statement.inserts = true;
            given = Some(columns);
            Vec::new()
        }
        Action::Update(set) => vec![When { matched: Matched::Both, condition: None, then: Then::Update(set) }],
        Action::Delete => vec![When { matched: Matched::Both, condition: None, then: Then::Delete }],
        Action::Merge(whens) => whens,
    };
    for when in &whens {
        match &when.then {
            Then::Insert(_) => statement.inserts = true,
            Then::Update(set) => {
                statement.updates = true;
                statement.sets.extend(set.iter().map(|(column, _)| column.clone()));
            }
            Then::Delete => statement.deletes = true,
            Then::Nothing => {}
        }
    }
    for (asked, takes, what) in [
        (statement.inserts, statement.hooks.inserter.is_some(), "inserts"),
        (statement.updates, statement.hooks.updater.is_some(), "updates"),
        (statement.deletes, statement.hooks.deleter.is_some(), "deletes"),
    ] {
        if asked && !takes {
            return takes_no(&name, what);
        }
    }
    if statement.mixes() && statement.hooks.merger.is_none() {
        return takes_no(&name, "a statement that mixes inserts, updates and deletes: it has no merge hook");
    }
    if (statement.updates || statement.deletes) && table.primary_keys.is_empty() {
        return refuse(format!("n6k-fusion writes rows by primary key, and {name} has no primary key"));
    }
    if statement.sets.iter().any(|c| table.primary_keys.contains(c)) {
        return refuse("n6k-fusion does not serve an UPDATE of a primary key yet".to_owned());
    }

    let source = match write.source {
        None => None,
        Some(Source::Rows(rows)) => Some(rows),
        Some(Source::Plan(plan)) => {
            let (batches, kept) = read(store, held, &plan).await?;
            Some(Rows::new(Arc::new(plan.schema().as_arrow().clone()), batches, kept))
        }
    };
    if given.is_some() {
        // Its rows are the source's.
        statement.kept.extend(source.iter().flat_map(|rows| rows.kept.iter().cloned()));
    }
    let own = match given {
        Some(columns) => Changes { inserts: whole(&table, &columns, source)?, ..Changes::default() },
        None => {
            let wanted: Vec<String> = table.readable().fields().iter().map(|f| f.name().clone()).collect();
            let (rows, mut kept) =
                visible_rows(store, held, &table, &wanted, write.select.filter(), Vec::new()).await?;
            let readable = concat_batches(&table.readable(), &rows)?;
            kept.add(&readable)?;
            drop(rows);
            kept.only([&readable])?;
            let grants = (write.update.filter(), write.delete.filter());
            Changes::of(&readable, source.as_ref(), write.condition, &whens, merges, grants).await?.only(all.len())?
        }
    };
    let mut kept = Kept::beside(&statement.kept);
    for batch in [&own.inserts, &own.updates, &own.deletes].into_iter().flatten() {
        kept.add(batch)?;
    }
    statement.kept.push(Arc::new(kept));
    own.check(&Policies {
        schema,
        table: named,
        insert: write.insert_check.filter(),
        update: write.update_check.filter(),
        shown: if write.returning { write.select.filter() } else { None },
    })?;
    let answer = if write.returning {
        output(own.returned(&table.arrow_schema, merges, &statement.kept)?)
    } else {
        Output::Count(own.count())
    };
    statement.changes.inserts.extend(own.inserts);
    statement.changes.updates.extend(own.updates);
    statement.changes.deletes.extend(own.deletes);
    held.statements.lock().expect("held lock poisoned").push(statement);
    Ok(answer)
}

impl Changes {
    pub fn count(&self) -> usize {
        [&self.inserts, &self.updates, &self.deletes].into_iter().flatten().map(RecordBatch::num_rows).sum()
    }

    /// What a write that returns its rows answers with: these, which have the columns of `table`.
    pub fn returned(&self, table: &SchemaRef, merges: bool, kept: &[Arc<Kept>]) -> Result<Rows> {
        let mut fields = table.fields().to_vec();
        if merges {
            fields.push(Arc::new(Field::new(MERGE_ACTION, DataType::Utf8, true)));
        }
        let schema = Arc::new(Schema::new(fields));
        let mut batches = Vec::new();
        for (changed, action) in [(&self.inserts, "INSERT"), (&self.updates, "UPDATE"), (&self.deletes, "DELETE")] {
            for batch in changed {
                let mut columns = batch.columns().to_vec();
                if merges {
                    columns.push(Arc::new(StringArray::from(vec![action; batch.num_rows()])));
                }
                batches.push(RecordBatch::try_new(Arc::clone(&schema), columns)?);
            }
        }
        Ok(Rows { schema, batches, kept: kept.to_vec() })
    }
}

/// The rows an INSERT gives `columns` of, with nulls for the rest.
fn whole(table: &TableInfo, columns: &[String], source: Option<Rows>) -> Result<Vec<RecordBatch>> {
    let schema = &table.arrow_schema;
    let given = match source {
        Some(rows) => rows.batches,
        None => {
            let one = RecordBatchOptions::new().with_row_count(Some(1));
            vec![RecordBatch::try_new_with_options(Arc::new(Schema::empty()), Vec::new(), &one)?]
        }
    };
    let whole = |batch: RecordBatch| {
        let values = schema.fields().iter().map(|field| match columns.iter().position(|c| c == field.name()) {
            Some(i) => fitted(batch.column(i), field),
            None => Ok(new_null_array(field.data_type(), batch.num_rows())),
        });
        let count = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        Ok(RecordBatch::try_new_with_options(Arc::clone(schema), values.collect::<Result<Vec<_>>>()?, &count)?)
    };
    given.into_iter().map(whole).collect()
}

/// Number the rows of each side, so that a pair tells which it is of.
const TARGET_ROW: &str = "n6k target row";
const SOURCE_ROW: &str = "n6k source row";

/// Each row of the table beside each of the source's it meets; rows without one are beside nulls.
struct Pairs {
    batch: RecordBatch,
    schema: DFSchema,
    context: SessionContext,
    _kept: Kept,
}

fn numbered(rows: &RecordBatch, number: &str) -> Result<RecordBatch> {
    let mut fields = rows.schema().fields().to_vec();
    fields.push(Arc::new(Field::new(number, DataType::UInt32, true)));
    let mut columns = rows.columns().to_vec();
    columns.push(Arc::new(UInt32Array::from_iter_values(0..rows.num_rows() as u32)));
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

impl Pairs {
    async fn find(old: &RecordBatch, source: Option<&Rows>, on: Option<Expr>, whens: &[When]) -> Result<Self> {
        let rules = Optimizer::new().rules.into_iter().chain([Arc::new(Checked) as _]).collect();
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_optimizer_rules(rules)
            .with_runtime_env(memory::runtime()?)
            .build();
        let context = SessionContext::new_with_state(state);
        let of = |batch: RecordBatch, name: &str| -> Result<_> {
            context.read_table(Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]])?))?.alias(name)
        };
        let mut kept = Kept::default();
        let target = of(numbered(old, TARGET_ROW)?, TARGET)?;
        let on = on.unwrap_or_else(|| lit(true));
        let frame = match source {
            None => target.filter(on)?,
            Some(source) => {
                let fields = source.schema.fields().iter().enumerate();
                let fields = fields.map(|(i, f)| f.as_ref().clone().with_name(format!("c{i}")).with_nullable(true));
                let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
                let batches = source.batches.iter();
                let batches = batches.map(|b| RecordBatch::try_new(Arc::clone(&schema), b.columns().to_vec()));
                let rows = concat_batches(&schema, &batches.collect::<Result<Vec<_>, _>>()?)?;
                if source.batches.len() > 1 {
                    kept.add(&rows)?;
                }
                let source = of(numbered(&rows, SOURCE_ROW)?, SOURCE)?;
                let needs = |matched| whens.iter().any(|w| w.matched == matched);
                let kind = match (needs(Matched::TargetOnly), needs(Matched::SourceOnly)) {
                    (true, true) => JoinType::Full,
                    (true, false) => JoinType::Left,
                    (false, true) => JoinType::Right,
                    (false, false) => JoinType::Inner,
                };
                target.join_on(source, kind, [on])?
            }
        };
        let schema = frame.schema().clone();
        let arrow = Arc::new(schema.as_arrow().clone());
        let mut found = frame.execute_stream().await?;
        let mut batches = Vec::new();
        while let Some(batch) = found.next().await {
            let batch = RecordBatch::try_new(Arc::clone(&arrow), batch?.columns().to_vec())?;
            kept.add(&batch)?;
            batches.push(batch);
        }
        let batch = concat_batches(&arrow, &batches)?;
        kept.add(&batch)?;
        kept.only([&batch])?;
        Ok(Self { batch, schema, context, _kept: kept })
    }

    fn rows(&self, number: &str) -> Option<&UInt32Array> {
        self.batch.column_by_name(number).map(|c| c.as_primitive::<UInt32Type>())
    }

    fn evaluate(&self, expr: &Expr, rows: &RecordBatch) -> Result<ArrayRef> {
        let expr = checked(expr.clone(), &self.schema)?.data;
        self.context.create_physical_expr(expr, &self.schema)?.evaluate(rows)?.into_array(rows.num_rows())
    }

    /// What the first clause that fits does to each pair. A clause's grant is of the rows it may reach: one it may
    /// not is left as it is.
    fn changes(
        &self,
        old: &RecordBatch,
        whens: &[When],
        merges: bool,
        grants: (Option<&Expr>, Option<&Expr>),
    ) -> Result<Changes> {
        let targets = self.rows(TARGET_ROW).expect("numbered by `find`");
        let sources = self.rows(SOURCE_ROW);
        let mut left: Vec<u32> = (0..self.batch.num_rows() as u32).collect();
        let mut changes = Changes::default();
        let mut changed = HashSet::new();
        for when in whens {
            let fits = |&pair: &u32| {
                let pair = pair as usize;
                let (target, source) = (targets.is_valid(pair), sources.is_none_or(|s| s.is_valid(pair)));
                match when.matched {
                    Matched::Both => target && source,
                    Matched::SourceOnly => !target,
                    Matched::TargetOnly => !source,
                }
            };
            let (mut taken, mut rest): (Vec<u32>, Vec<u32>) = left.iter().partition(|p| fits(p));
            if let Some(condition_of) = &when.condition {
                let rows = take_record_batch(&self.batch, &UInt32Array::from(taken.clone()))?;
                let holds = self.evaluate(condition_of, &rows)?;
                let holds = condition(&holds)?;
                let mut i = 0;
                taken.retain(|&pair| {
                    let keeps = holds.is_valid(i) && holds.value(i);
                    i += 1;
                    if !keeps {
                        rest.push(pair);
                    }
                    keeps
                });
            }
            left = rest;
            let reach = match when.then {
                Then::Update(_) => grants.0,
                Then::Delete => grants.1,
                Then::Insert(_) | Then::Nothing => None,
            };
            let mut rows = Vec::new();
            if matches!(when.then, Then::Update(_) | Then::Delete) {
                let reached = meeting(old, reach)?;
                for pair in taken {
                    let target = targets.value(pair as usize);
                    if !reached.value(target as usize) {
                        continue;
                    }
                    if changed.insert(target) {
                        rows.push((pair, target));
                    } else if merges {
                        return Err(DataFusionError::Execution(
                            "MERGE would change a row twice: several rows of its source meet it".to_owned(),
                        ));
                    }
                }
            } else {
                rows.extend(taken.into_iter().map(|pair| (pair, 0)));
            }
            if rows.is_empty() {
                continue;
            }
            let pairs = take_record_batch(&self.batch, &UInt32Array::from_iter_values(rows.iter().map(|r| r.0)))?;
            let before = || take_record_batch(old, &UInt32Array::from_iter_values(rows.iter().map(|r| r.1)));
            let schema = old.schema();
            let with = |set: &[(String, Expr)], otherwise: &dyn Fn(usize) -> ArrayRef| -> Result<RecordBatch> {
                let values: BTreeMap<&str, &Expr> = set.iter().map(|(c, e)| (c.as_str(), e)).collect();
                let columns =
                    schema.fields().iter().enumerate().map(|(i, field)| match values.get(field.name().as_str()) {
                        Some(value) => fitted(&self.evaluate(value, &pairs)?, field),
                        None => Ok(otherwise(i)),
                    });
                Ok(RecordBatch::try_new(Arc::clone(&schema), columns.collect::<Result<Vec<_>>>()?)?)
            };
            match &when.then {
                Then::Insert(set) => {
                    let null = |i: usize| new_null_array(schema.field(i).data_type(), pairs.num_rows());
                    changes.inserts.push(with(set, &null)?);
                    changes.given.push(set.iter().map(|(column, _)| column.clone()).collect());
                }
                Then::Update(set) => {
                    let before = before()?;
                    changes.updates.push(with(set, &|i| Arc::clone(before.column(i)))?);
                }
                Then::Delete => changes.deletes.push(before()?),
                Then::Nothing => {}
            }
        }
        Ok(changes)
    }
}
