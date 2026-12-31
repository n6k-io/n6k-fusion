//! What writing a table takes alike in every `Dialect`: each database runs it in statements of its own.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use n6k_fusion_common::types::{ColumnError, Type, TypeError};
use n6k_fusion_common::typing::{Column, Expr, Is, Reader};
use n6k_fusion_protocol::extension::{ClauseThen, ClauseWhen, Verb};
use n6k_fusion_protocol::plan::walk_write;
use n6k_fusion_protocol::provider::{Declared, Error, ErrorKind, MERGE_ACTION, ROW_ID, Write};
use n6k_fusion_protocol::substrait::proto::Expression;

use crate::relation::Renderer;
use crate::{Dialect, Filter, Granted, Granting, Params, ROW, Served, Table, columns};

/// What a statement calls the source of a write. Its columns are named so that a grant's filter, which is over `ROW`,
/// can mean none of them.
pub const FROM: &str = "n6k_from";

/// What a statement calls a source's column `at`.
pub fn source_column(at: usize) -> String {
    format!("n6k_c{at}")
}

pub enum Action {
    /// Each names the column its place in the source sets. Without a source, one row of defaults.
    Insert(Vec<String>),
    Update(Vec<(String, Expr)>),
    Delete,
    Merge(Vec<When>),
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

fn not_served(what: impl std::fmt::Display) -> Error {
    Error::not_implemented(format!("n6k-fusion does not serve {what}"))
}

/// A write a client may make, read.
pub struct Writer<'a, D: Dialect> {
    pub granting: &'a Granting<'a, D>,
    pub write: &'a Write,
    pub table: &'a Table<D::Column>,
    pub action: Action,
    condition: Option<Expr>,
    /// What its expressions are over, and what a statement calls each.
    input: Vec<Column>,
    names: Vec<String>,
}

impl<'a, D: Dialect> Writer<'a, D> {
    /// `source` is what the columns of its source are.
    pub fn new(
        granting: &'a Granting<'a, D>,
        write: &'a Write,
        declared: &[Declared],
        source: Option<&[Type]>,
    ) -> Result<Self, Error> {
        walk_write(&mut write.clone(), declared)?;
        granting.grants.check(write)?;
        let table = granting.table(&write.schema, &write.table);
        let table = table.ok_or_else(|| Error::refused(format!("the table {:?}", [&write.schema, &write.table])))?;
        let (own, mut input, mut names) = (columns::<D>(table), Vec::new(), Vec::new());
        if write.returning() {
            readable(&own)?;
        }
        for name in &write.target_columns {
            let column = own.iter().find(|column| column.name == *name);
            input.push(column.ok_or_else(|| no_column(write, name))?.clone());
            names.push(match table.columns.iter().find(|column| column.name() == name) {
                Some(column) if column.is_supported() => D::served_column(ROW, column),
                Some(column) => format!("{ROW}.{}", D::quoted(column.name())),
                None => D::row_id(ROW),
            });
        }
        for (at, of) in source.unwrap_or_default().iter().enumerate() {
            input.push(Column::new(source_column(at), of.clone()));
            names.push(format!("{FROM}.{}", source_column(at)));
        }
        let mut reading = Reading { reader: Reader::new(declared, &|_, _| Err(no_table())), input: &input };
        let condition = reading.maybe(write.condition.as_ref())?;
        let action = reading.action(write, source.map(<[Type]>::len))?;
        let writer = Self { granting, write, table, action, condition, input, names };
        writer.check_sets(&own)?;
        Ok(writer)
    }

    /// An error if it sets a column whose type is not supported. A client sets those it was given no value for to NULL.
    fn check_sets(&self, own: &[Column]) -> Result<(), Error> {
        let sets: Vec<&(String, Expr)> = match &self.action {
            Action::Insert(columns) => {
                let distinct: std::collections::BTreeSet<&String> = columns.iter().collect();
                if distinct.len() != columns.len() {
                    return Err(Error::invalid("an INSERT names each column it sets once"));
                }
                columns.iter().try_for_each(|column| self.column(column).map(drop))?;
                Vec::new()
            }
            Action::Update(set) => set.iter().collect(),
            Action::Delete => Vec::new(),
            Action::Merge(whens) => {
                let sets = whens.iter().filter_map(|when| match &when.then {
                    Then::Insert(set) | Then::Update(set) => Some(set),
                    Then::Delete | Then::Nothing => None,
                });
                sets.flatten().collect()
            }
        };
        for (name, value) in sets {
            self.column(name)?;
            if !matches!(value.is, Is::Null) {
                writable(own, name, &value.of)?;
            }
        }
        Ok(())
    }

    pub fn column(&self, name: &str) -> Result<&'a D::Column, Error> {
        let table: &'a Table<D::Column> = self.table;
        table.columns.iter().find(|column| column.name() == name).ok_or_else(|| no_column(self.write, name))
    }

    /// An error if values of `given` cannot be made for the column `name`.
    pub fn writable(&self, name: &str, given: &Type) -> Result<(), Error> {
        writable(&columns::<D>(self.table), name, given)
    }

    pub fn name(&self) -> String {
        format!("{}.{}", D::quoted(&self.write.schema), D::quoted(&self.write.table))
    }

    pub fn granted(&self, verb: &str) -> Granted {
        self.granting.grants.get(&self.write.schema, &self.write.table, verb).cloned().unwrap_or_default()
    }

    /// `expr`, one of the write's own.
    pub fn expr<G>(&self, expr: &Expr, params: &mut Params<G>) -> Result<String, Error> {
        Renderer::<D, G>::new(self.granting, params, true).expr(expr, &self.names)
    }

    /// Whether `expr` can fail on a row of the table.
    fn can_fail(&self, expr: &Expr) -> bool {
        let narrows = |name: &str| self.table.columns.iter().any(|column| column.name() == name && column.narrows());
        let mut read = self.input.iter().enumerate();
        expr.can_fail() || read.any(|(at, column)| narrows(&column.name) && expr.reads(at))
    }

    /// Rows, called `ROW`, that meet the client's condition and that it may reach. A database runs the parts of an `AND`
    /// in an order of its own, and an error from a client's part can tell of a row it may not reach, so a part that can
    /// fail waits for the rest.
    pub fn reached<G>(&self, grants: &[&Option<Filter>], params: &mut Params<G>) -> Result<String, Error> {
        let reachable = grants.iter().filter_map(|grant| grant.as_ref()).map(|grant| grant.write::<D, G>(params));
        let reachable = reachable.collect::<Vec<_>>().join(" AND ");
        let Some(condition) = &self.condition else {
            return Ok(if reachable.is_empty() { "TRUE".to_owned() } else { reachable });
        };
        let can_fail = self.can_fail(condition);
        let condition = self.expr(condition, params)?;
        Ok(match (reachable.is_empty(), can_fail) {
            (true, _) => condition,
            (false, false) => format!("{reachable} AND {condition}"),
            (false, true) => format!("CASE WHEN {reachable} THEN {condition} ELSE FALSE END"),
        })
    }

    /// What a write answers of each row, called `ROW`: the row, if it is asked back, then whether it keeps to `check`,
    /// and whether the client may see it.
    pub fn returning<G>(&self, check: &Option<Filter>, new: bool, params: &mut Params<G>) -> String {
        self.returning_of(ROW, check, new, params)
    }

    /// As `returning`, of the row called `row`.
    pub fn returning_of<G>(&self, row: &str, check: &Option<Filter>, new: bool, params: &mut Params<G>) -> String {
        let mut items = Vec::new();
        if self.write.returning() {
            items.extend(self.table.columns.iter().map(|column| D::served_column(row, column)));
        }
        let shown = if self.write.returning() && new { self.granted("select").filter } else { None };
        for filter in [check, &shown] {
            let keeps = filter.as_ref().map(|filter| format!("({}) IS TRUE", filter.write::<D, G>(params)));
            items.push(keeps.unwrap_or_else(|| "TRUE".to_owned()));
        }
        items.join(", ")
    }

    /// Each column `set`, quoted, and its value as the column takes it.
    pub fn assignments<G>(
        &self,
        set: &[(String, Expr)],
        params: &mut Params<G>,
    ) -> Result<Vec<(String, String)>, Error> {
        let of = |(name, value): &(String, Expr)| {
            Ok((D::quoted(name), D::assigned(&self.expr(value, params)?, self.column(name)?)))
        };
        set.iter().map(of).collect()
    }

    /// The columns of what RETURNING answers.
    pub fn returning_schema(&self) -> SchemaRef {
        let served = D::served(&self.table.columns);
        let mut fields: Vec<Field> =
            served.arrow().fields().iter().map(|field| field.as_ref().clone().with_nullable(true)).collect();
        if self.write.merge {
            fields.push(Field::new(MERGE_ACTION, DataType::Utf8, true));
        }
        Arc::new(Schema::new(fields))
    }

    pub fn broken_policy(&self, verb: &str) -> Error {
        let message = format!("a row breaks the {verb} policy on {}.{}", self.write.schema, self.write.table);
        Error::new(ErrorKind::Permission, message)
    }

    pub fn hidden_returned(&self) -> Error {
        let of = format!("{}.{}", self.write.schema, self.write.table);
        Error::new(ErrorKind::Permission, format!("RETURNING would show a row the select policy on {of} hides"))
    }
}

fn no_table() -> Error {
    Error::refused("a table within a write's expressions")
}

fn no_column(write: &Write, name: &str) -> Error {
    Error::invalid(format!("{}.{} has no column {name:?}", write.schema, write.table))
}

fn readable(columns: &[Column]) -> Result<(), Error> {
    columns.iter().find_map(|column| column.unread.clone()).map_or(Ok(()), |unread| Err(unread.into()))
}

/// Of one the database reads the type of itself, a value is its text.
fn writable(own: &[Column], name: &str, given: &Type) -> Result<(), Error> {
    if name == ROW_ID {
        return Ok(());
    }
    let unread = own.iter().find(|column| column.name == name).and_then(|column| column.unread.clone());
    unread.map_or(Ok(()), |ColumnError { column, error }| {
        let error = match error {
            TypeError::AtSource(_) if *given == Type::Text => return Ok(()),
            TypeError::AtSource(named) => TypeError::Unsupported(named),
            other => other,
        };
        Err(ColumnError { column, error }.into())
    })
}

struct Reading<'a> {
    reader: Reader<'a>,
    input: &'a [Column],
}

impl Reading<'_> {
    fn maybe(&mut self, expression: Option<&Expression>) -> Result<Option<Expr>, Error> {
        expression.map(|expression| self.reader.expression(expression, self.input)).transpose()
    }

    fn set(&mut self, columns: &[String], values: &[Expression]) -> Result<Vec<(String, Expr)>, Error> {
        if values.len() != columns.len() {
            return Err(Error::invalid("a write gives each column it sets one value"));
        }
        let set = columns.iter().zip(values);
        set.map(|(column, value)| Ok((column.clone(), self.reader.expression(value, self.input)?))).collect()
    }

    fn action(&mut self, write: &Write, source: Option<usize>) -> Result<Action, Error> {
        if write.merge {
            let mut whens = Vec::new();
            for clause in &write.actions {
                let matched = match clause.when {
                    ClauseWhen::Matched => Matched::Both,
                    ClauseWhen::NotMatchedByTarget => Matched::SourceOnly,
                    ClauseWhen::NotMatchedBySource => Matched::TargetOnly,
                };
                let then = match clause.then {
                    ClauseThen::Update if matched != Matched::SourceOnly => {
                        Then::Update(self.set(&clause.columns, &clause.values)?)
                    }
                    ClauseThen::Delete if matched != Matched::SourceOnly => Then::Delete,
                    ClauseThen::Insert if matched == Matched::SourceOnly => {
                        Then::Insert(self.set(&clause.columns, &clause.values)?)
                    }
                    ClauseThen::Nothing => Then::Nothing,
                    other => return Err(not_served(format!("a MERGE clause that does {other:?}"))),
                };
                whens.push(When { matched, condition: self.maybe(clause.condition.as_ref())?, then });
            }
            return Ok(Action::Merge(whens));
        }
        if write.on_conflict != 0 {
            return Err(not_served("this ON CONFLICT"));
        }
        match write.verb {
            Verb::Insert if source.unwrap_or_default() != write.set_columns.len() => {
                Err(Error::invalid("an INSERT names each column it sets once"))
            }
            Verb::Insert => Ok(Action::Insert(write.set_columns.clone())),
            Verb::Update if write.set_columns.is_empty() => Err(Error::invalid("an UPDATE sets no column")),
            Verb::Update => Ok(Action::Update(self.set(&write.set_columns, &write.values)?)),
            Verb::Delete => Ok(Action::Delete),
            Verb::Create => Err(not_served("CREATE TABLE AS")),
        }
    }
}
