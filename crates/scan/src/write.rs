//! A write to a source's table: which of its rows change is worked out here, and handed to the table's hook at COMMIT.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use datafusion::arrow::array::new_null_array;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::{DFSchema, TableReference};
use datafusion::error::Result;
use datafusion::logical_expr::Expr;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_common::memory::RowReservation;
use n6k_fusion_common::types::{ColumnError, TypeError};
use n6k_fusion_protocol::extension::{ClauseThen, ClauseWhen, Verb};
use n6k_fusion_protocol::plan::walk_write;
use n6k_fusion_protocol::provider::{self, Change, Declared, Error, Write, Written};
use n6k_fusion_protocol::substrait::proto::{Expression, Plan, PlanRel, RelRoot, plan_rel};

use crate::changes::{Changes, Policies};
use crate::error::{external, said};

use crate::reader::{self, Reader};
use crate::scanned::{self, Deleter, Inserter, Merger, Source, SourceTable, Updater, state};
use crate::table::Tables;

/// How a write's expressions qualify the columns of the table it writes.
pub const TARGET: &str = "target";
/// And those of its source, which are `c0, c1, …`.
pub const SOURCE: &str = "source";

#[derive(Clone, Debug)]
pub struct Rows {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
    /// What counts them in the client's memory.
    pub(crate) kept: Vec<Arc<RowReservation>>,
}

impl Rows {
    /// All of `rows`, counted.
    async fn of(mut rows: provider::Rows) -> Result<Self, Error> {
        let (mut batches, mut kept) = (Vec::new(), RowReservation::default());
        while let Some(batch) = rows.batches.try_next().await? {
            kept.add(&batch)?;
            batches.push(batch);
        }
        let schema = batches.first().map_or(rows.schema, RecordBatch::schema);
        Ok(Self { schema, batches, kept: vec![Arc::new(kept)] })
    }

    fn sent(self) -> provider::Rows {
        let Self { schema, batches, kept } = self;
        let batches = futures::stream::iter(batches).map(move |batch| {
            let _ = &kept;
            Ok(batch)
        });
        provider::Rows { schema, batches: batches.boxed() }
    }
}

pub struct When {
    pub matched: Matched,
    pub condition: Option<Expr>,
    pub then: Then,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Matched {
    Both,
    /// A row of the source's that no row of the table meets.
    SourceOnly,
    TargetOnly,
}

pub enum Then {
    Insert(Vec<(String, Expr)>),
    Update(Vec<(String, Expr)>),
    Delete,
    Nothing,
}

enum Action {
    /// Each names the column its place in the source sets. Without a source, one row of defaults.
    Insert(Vec<String>),
    /// For each pair, and each row without one, the first that fits.
    Change(Vec<When>),
}

fn not_served(what: impl std::fmt::Display) -> Error {
    Error::not_implemented(format!("n6k-fusion does not serve {what}"))
}

/// A write's expressions, over the columns of its table, then its source's.
struct Scope<'a> {
    reader: &'a Reader<'a>,
    schema: DFSchema,
}

impl<'a> Scope<'a> {
    fn new(reader: &'a Reader<'a>, write: &Write, table: &SourceTable, source: Option<&SchemaRef>) -> Result<Self> {
        let (target, mut columns) = (table.readable(), Vec::new());
        for column in &write.target_columns {
            let field = target.field_with_name(column)?.clone().with_nullable(true);
            columns.push((Some(TableReference::bare(TARGET)), Arc::new(field)));
        }
        for (i, field) in source.iter().flat_map(|source| source.fields()).enumerate() {
            let field = field.as_ref().clone().with_name(format!("c{i}")).with_nullable(true);
            columns.push((Some(TableReference::bare(SOURCE)), Arc::new(field)));
        }
        Ok(Self { reader, schema: DFSchema::new_with_metadata(columns, HashMap::new())? })
    }

    async fn maybe(&self, expression: Option<&Expression>) -> Result<Option<Expr>, Error> {
        match expression {
            Some(expression) => self.reader.expression(expression, &self.schema).await.map(Some).map_err(said),
            None => Ok(None),
        }
    }

    async fn set(&self, columns: &[String], values: &[Expression]) -> Result<Vec<(String, Expr)>, Error> {
        if values.len() != columns.len() {
            return Err(Error::invalid("a write gives each column it sets one value"));
        }
        let mut set = Vec::new();
        for (column, value) in columns.iter().zip(values) {
            set.push((column.clone(), self.reader.expression(value, &self.schema).await.map_err(said)?));
        }
        Ok(set)
    }

    async fn action(&self, write: &Write, source: Option<&SchemaRef>, table: &SourceTable) -> Result<Action, Error> {
        if write.merge {
            let mut whens = Vec::new();
            for clause in &write.actions {
                let matched = match clause.when {
                    ClauseWhen::Matched => Matched::Both,
                    ClauseWhen::NotMatchedByTarget => Matched::SourceOnly,
                    ClauseWhen::NotMatchedBySource => Matched::TargetOnly,
                };
                let set = || self.set(&clause.columns, &clause.values);
                let then = match clause.then {
                    ClauseThen::Update if matched != Matched::SourceOnly => Then::Update(set().await?),
                    ClauseThen::Delete if matched != Matched::SourceOnly => Then::Delete,
                    ClauseThen::Insert if matched == Matched::SourceOnly => Then::Insert(set().await?),
                    ClauseThen::Nothing => Then::Nothing,
                    other => return Err(not_served(format!("a MERGE clause that does {other:?}"))),
                };
                whens.push(When { matched, condition: self.maybe(clause.condition.as_ref()).await?, then });
            }
            return Ok(Action::Change(whens));
        }
        if write.on_conflict != 0 {
            return Err(not_served("this ON CONFLICT"));
        }
        let columns = &write.set_columns;
        let every = |then| Ok(Action::Change(vec![When { matched: Matched::Both, condition: None, then }]));
        match write.verb {
            Verb::Insert => {
                let distinct: BTreeSet<&String> = columns.iter().collect();
                if distinct.len() != columns.len() || source.map_or(0, |of| of.fields().len()) != columns.len() {
                    return Err(Error::invalid("an INSERT names each column it sets once"));
                }
                if let Some(unknown) = columns.iter().find(|column| table.columns.get(column).is_none()) {
                    return Err(Error::invalid(format!("an INSERT sets {unknown:?}, which is not a column")));
                }
                Ok(Action::Insert(columns.clone()))
            }
            Verb::Update => {
                let set = self.set(columns, &write.values).await?;
                if set.is_empty() {
                    return Err(Error::invalid("an UPDATE sets no column"));
                }
                every(Then::Update(set))
            }
            Verb::Delete => every(Then::Delete),
            Verb::Create => Err(not_served("CREATE TABLE AS")),
        }
    }
}

/// What one statement changes, until COMMIT hands it to the table's hook.
pub struct Statement {
    table: SourceTable,
    hooks: Hooks,
    changes: Changes,
    /// The columns its updates set.
    sets: BTreeSet<String>,
    inserts: bool,
    updates: bool,
    deletes: bool,
    kept: Vec<Arc<RowReservation>>,
}

struct Hooks {
    inserter: Option<Arc<dyn Inserter>>,
    updater: Option<Arc<dyn Updater>>,
    deleter: Option<Arc<dyn Deleter>>,
    merger: Option<Arc<dyn Merger>>,
}

impl Statement {
    fn new(source: &dyn Source, table: &SourceTable) -> Self {
        let (schema, name) = (table.schema.as_str(), table.name.as_str());
        let hooks = Hooks {
            inserter: source.inserter(schema, name),
            updater: source.updater(schema, name),
            deleter: source.deleter(schema, name),
            merger: source.merger(schema, name),
        };
        Self {
            table: table.clone(),
            hooks,
            changes: Changes::default(),
            sets: BTreeSet::new(),
            inserts: false,
            updates: false,
            deletes: false,
            kept: Vec::new(),
        }
    }

    fn mixes(&self) -> bool {
        usize::from(self.inserts) + usize::from(self.updates) + usize::from(self.deletes) > 1
    }

    /// Notes what `action` does; an error if the table does not take it.
    fn does(&mut self, action: &Action) -> Result<(), Error> {
        let name = format!("{}.{}", self.table.schema, self.table.name);
        match action {
            Action::Insert(_) => self.inserts = true,
            Action::Change(whens) => {
                for when in whens {
                    match &when.then {
                        Then::Insert(_) => self.inserts = true,
                        Then::Update(set) => {
                            self.updates = true;
                            self.sets.extend(set.iter().map(|(column, _)| column.clone()));
                        }
                        Then::Delete => self.deletes = true,
                        Then::Nothing => {}
                    }
                }
            }
        }
        let refused =
            |what: &str| Err(Error::new(provider::ErrorKind::Permission, format!("{name} does not take {what}")));
        for (asked, takes, what) in [
            (self.inserts, self.hooks.inserter.is_some(), "inserts"),
            (self.updates, self.hooks.updater.is_some(), "updates"),
            (self.deletes, self.hooks.deleter.is_some(), "deletes"),
        ] {
            if asked && !takes {
                return refused(what);
            }
        }
        if self.mixes() && self.hooks.merger.is_none() {
            return refused("a statement that mixes inserts, updates and deletes: it has no merge hook");
        }
        let keys = &self.table.primary_keys;
        if (self.updates || self.deletes) && keys.is_empty() {
            let why = format!("n6k-fusion writes rows by primary key, and {name} has no primary key");
            return Err(Error::not_implemented(why));
        }
        if self.sets.iter().any(|column| keys.contains(column)) {
            return Err(not_served("an UPDATE of a primary key yet"));
        }
        Ok(())
    }

    /// Calls the one hook that takes all of it; blocking.
    pub fn apply(self) -> Result<(), Error> {
        let (mixes, count) = (self.mixes(), self.changes.count());
        let Self { table, hooks, changes, sets, inserts, updates, deletes, kept } = self;
        let schema = table.columns.arrow();
        let all: Vec<String> = schema.fields().iter().map(|field| field.name().clone()).collect();
        let columns: Vec<String> = all.iter().filter(|column| sets.contains(*column)).cloned().collect();
        let keys = &table.primary_keys;
        let part = |batches: &[RecordBatch], columns: &[String]| -> Result<Rows> {
            let at = columns.iter().map(|column| schema.index_of(column)).collect::<Result<Vec<_>, _>>()?;
            let batches = batches.iter().map(|batch| batch.project(&at)).collect::<Result<_, _>>()?;
            Ok(Rows { schema: Arc::new(schema.project(&at)?), batches, kept: kept.clone() })
        };
        let set: Vec<String> = keys.iter().chain(&columns).cloned().collect();
        let new = part(&changes.inserts, &all).map_err(said)?;
        let set = part(&changes.updates, &set).map_err(said)?;
        let gone = part(&changes.deletes, keys).map_err(said)?;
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
        done.map_err(|e| Error::new(provider::ErrorKind::Other, format!("{what} {}.{}: {e}", table.schema, table.name)))
    }
}

/// Works out `change`, and adds it to the statements a transaction holds.
pub async fn write(
    from: &dyn Source,
    tables: &Tables,
    held: &mut Vec<Statement>,
    mut change: Change,
) -> Result<Written, Error> {
    walk_write(&mut change.write, &change.declared)?;
    let Change { write, declared, source, continues, .. } = change;
    let (schema, name) = (write.schema.as_str(), write.table.as_str());
    tables.grants().check(&write)?;
    let granted = |verb| tables.grants().verb(schema, name, verb);
    let table = tables.find(schema, name);
    let table = table.ok_or_else(|| Error::refused(format!("the table {:?}", [schema, name])))?;
    let source = match source {
        None => None,
        Some(provider::Source::Rows(rows)) => Some(Rows::of(rows).await?),
        Some(provider::Source::Plan(relation)) => {
            let names = (0..write.source_width).map(|i| format!("c{i}")).collect();
            let root = plan_rel::RelType::Root(RelRoot { input: Some(*relation), names });
            let plan = Plan {
                relations: vec![PlanRel { rel_type: Some(root) }],
                extensions: declared.clone(),
                ..Plan::default()
            };
            Some(Rows::of(scanned::rows(plan, tables).await.map_err(said)?).await?)
        }
    };
    let (action, condition) = read(&write, &declared, tables, table, source.as_ref().map(|rows| &rows.schema)).await?;
    let mut statement = if continues {
        let same =
            held.pop().filter(|before| (&before.table.schema, &before.table.name) == (&table.schema, &table.name));
        same.ok_or_else(|| Error::new(provider::ErrorKind::Internal, "no write to continue"))?
    } else {
        Statement::new(from, table)
    };
    statement.does(&action)?;
    let own = work_out(&write, tables, table, &mut statement, action, condition, source).await.map_err(said)?;
    let mut kept = RowReservation::beside(&statement.kept);
    for batch in [&own.inserts, &own.updates, &own.deletes].into_iter().flatten() {
        kept.add(batch)?;
    }
    statement.kept.push(Arc::new(kept));
    let check = |verb| granted(verb).and_then(|(_, check)| check);
    let shown = granted("select").and_then(|(filter, _)| filter).filter(|_| write.returning());
    let policies = Policies { schema, table: name, insert: check("insert"), update: check("update"), shown };
    own.check(&policies).map_err(said)?;
    let written = if write.returning() {
        let rows = own.returned(table.columns.arrow(), write.merge, &statement.kept).map_err(said)?;
        Written::Rows(rows.sent())
    } else {
        Written::Count(own.count() as u64)
    };
    statement.changes.inserts.extend(own.inserts);
    statement.changes.updates.extend(own.updates);
    statement.changes.deletes.extend(own.deletes);
    held.push(statement);
    Ok(written)
}

/// What `write` does, and to which rows.
async fn read(
    write: &Write,
    declared: &Vec<Declared>,
    tables: &Tables,
    table: &SourceTable,
    source: Option<&SchemaRef>,
) -> Result<(Action, Option<Expr>), Error> {
    if write.returning() {
        table.columns.clone().supported()?;
    }
    let (state, extensions) = (state().map_err(said)?, reader::extensions(declared).map_err(said)?);
    let reader = Reader::new(&extensions, &state, tables);
    let scope = Scope::new(&reader, write, table, source).map_err(said)?;
    let condition = scope.maybe(write.condition.as_ref()).await?;
    let action = scope.action(write, source, table).await?;
    check_sets(table, &action)?;
    Ok((action, condition))
}

async fn work_out(
    write: &Write,
    tables: &Tables,
    table: &SourceTable,
    statement: &mut Statement,
    action: Action,
    condition: Option<Expr>,
    source: Option<Rows>,
) -> Result<Changes> {
    let whens = match action {
        Action::Insert(columns) => {
            // The hook may fill in a column left out, after this has answered.
            if write.returning() && columns.len() < table.columns.iter().count() {
                let of = format!("{}.{}", table.schema, table.name);
                let why = format!("RETURNING from {of} needs an INSERT that gives every column a value");
                return Err(external(Error::not_implemented(why)));
            }
            // Its rows are the source's.
            statement.kept.extend(source.iter().flat_map(|rows| rows.kept.iter().cloned()));
            let inserts = fill_missing_with_nulls(table, &columns, source)?;
            return Ok(Changes { inserts, ..Changes::default() });
        }
        Action::Change(whens) => whens,
    };
    let (rows, _kept) = tables.all(table).await?;
    let reach = |verb| tables.grants().verb(&table.schema, &table.name, verb).and_then(|(filter, _)| filter);
    let grants = (reach("update"), reach("delete"));
    let changes = Changes::of(&rows, source.as_ref(), condition, &whens, write.merge, grants).await?;
    changes.with_first_columns(table.columns.iter().count())
}

/// An error if `action` sets a column whose type is not supported. A client sets those it was given no value for to NULL.
fn check_sets(table: &SourceTable, action: &Action) -> Result<(), ColumnError> {
    let Action::Change(whens) = action else { return Ok(()) };
    let is_null = |value: &Expr| match value {
        Expr::Cast(cast) => matches!(&*cast.expr, Expr::Literal(value, _) if value.is_null()),
        value => matches!(value, Expr::Literal(value, _) if value.is_null()),
    };
    for when in whens {
        let (Then::Insert(set) | Then::Update(set)) = &when.then else { continue };
        for (name, _) in set.iter().filter(|(_, value)| !is_null(value)) {
            let missing = || ColumnError { column: name.clone(), error: TypeError::Missing };
            table.columns.get(name).ok_or_else(missing)?.writable()?;
        }
    }
    Ok(())
}

/// The rows an INSERT gives `columns` of, with nulls for the rest.
fn fill_missing_with_nulls(table: &SourceTable, columns: &[String], source: Option<Rows>) -> Result<Vec<RecordBatch>> {
    let given = match source {
        Some(rows) => rows.batches,
        None => {
            let one = RecordBatchOptions::new().with_row_count(Some(1));
            vec![RecordBatch::try_new_with_options(Arc::new(Schema::empty()), Vec::new(), &one)?]
        }
    };
    let whole = |batch: RecordBatch| {
        let values = table.columns.iter().map(|column| match columns.iter().position(|c| *c == column.name) {
            Some(i) => {
                if batch.column(i).logical_null_count() < batch.num_rows() {
                    column.writable().map_err(external)?;
                }
                let fitted = column.data_type.fit_of(batch.schema_ref().field(i), batch.column(i));
                fitted.map_err(|error| external(ColumnError { column: column.name.clone(), error }))
            }
            None => Ok(new_null_array(&column.data_type.storage(), batch.num_rows())),
        });
        let values = values.collect::<Result<Vec<_>>>()?;
        let count = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        Ok(RecordBatch::try_new_with_options(Arc::clone(table.columns.arrow()), values, &count)?)
    };
    given.into_iter().map(whole).collect()
}
