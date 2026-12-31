//! Writes a plan as one SQL statement, for a database whose `Dialect` says how it differs. Every relation gets a name of
//! its own and numbered columns, so no name from a client reaches the database, and every constant is written by the
//! dialect.

mod grants;
mod relation;
pub mod signatures;
#[cfg(test)]
mod tests;
pub mod write;

use std::collections::HashMap;
use std::fmt::Display;

use arrow::array::ArrayRef;
use n6k_fusion_common::types::{Columns, Int, Type};
use n6k_fusion_common::typing::{Column, Compare, Reader, Relation};
use n6k_fusion_protocol::provider::{Error, ROW_ID};
use n6k_fusion_protocol::substrait::proto::{Plan, Rel};

pub use grants::{Filter, Granted, Grants, Trial, Tried, ensure_bound, fit, trials};
pub use n6k_fusion_protocol::provider::Declared;
pub use sqlparser;

use sqlparser::tokenizer::TokenWithSpan;

/// What a statement calls the row of a table that it reads or writes. A grant's filter is over it.
pub const ROW: &str = "n6k_row";

/// A column of a table, as a `Dialect` describes it.
pub trait Served {
    fn name(&self) -> &str;
    /// Whether its own type is; only the database reads it if not.
    fn is_supported(&self) -> bool;
    /// Served as a narrower type than its own, which may not hold every value: reading it can fail.
    fn narrows(&self) -> bool {
        false
    }
}

/// How a call is written.
pub struct Called {
    pub args: Vec<String>,
    /// Whether its answer is to be cast to the type it has here.
    pub is_cast: bool,
}

impl Called {
    pub fn plain(args: &[String]) -> Option<Self> {
        Some(Self { args: args.to_vec(), is_cast: false })
    }
}

/// How a database's SQL differs.
pub trait Dialect: 'static {
    type Column: Served;
    /// In errors.
    const NAME: &'static str;
    /// Whether it takes a `FULL JOIN`.
    const FULL_JOIN: bool = true;
    /// Whether `fence` can keep what reads a query from running on the rows it drops.
    const FENCES: bool = true;
    /// Whether `value IN (SELECT …)` may be used as a value: NULL where only a NULL keeps it from being told.
    const IN_SUBQUERY: bool = true;
    /// Whether it numbers rows in no order of their own.
    const UNORDERED_NUMBERS: bool = true;
    /// Its type for a condition used as a value, of 1 and 0, where a condition is not a value nor a value a condition.
    /// A BOOLEAN that `call` or `over_rows` gives is then a value.
    const BIT: Option<&'static str> = None;
    /// Whether `GROUP BY 1` is by the first column selected.
    const ORDINALS: bool = true;
    /// Whether an aggregate takes a `FILTER`.
    const FILTERS: bool = true;
    /// Whether an aggregate takes an `ORDER BY` among its arguments.
    const SORTED_AGGREGATES: bool = true;
    /// Whether it has an `INTERSECT ALL` and an `EXCEPT ALL`.
    const SET_ALL: bool = true;
    /// Whether a query within another takes a `WITH`, and an `ORDER BY` without a limit.
    const NESTS: bool = true;
    /// Whether a query within another may have a column without a name.
    const UNNAMED: bool = true;
    /// Whether an `ORDER BY` takes a constant, and a key it has already.
    const CONSTANT_KEYS: bool = true;
    /// Whether a window needs no `ORDER BY`, and every call over one takes a frame.
    const BARE_WINDOWS: bool = true;

    /// For the words of a grant's filter.
    fn words() -> &'static dyn sqlparser::dialect::Dialect;
    /// An error for a grant's filter it may not read as `words` does.
    fn check_filter(_words: &[TokenWithSpan]) -> Result<(), String> {
        Ok(())
    }
    fn quoted(name: &str) -> String {
        quoted(name)
    }
    /// A table's columns, as they are served.
    fn served(columns: &[Self::Column]) -> Columns;
    /// The `n`th value a statement is given, from 1.
    fn parameter(n: usize) -> String;
    fn constant(value: &ArrayRef, of: &Type) -> Result<String, Error>;
    fn null(of: &Type) -> String;
    fn cast(value: &str, from: &Type, to: &Type) -> Result<String, Error>;
    /// A cast of a column of a type that is not supported.
    fn cast_at_source(column: &str, to: &Type) -> Result<String, Error>;
    /// `value` as the type its source calls `named`, which a column of that type is compared with.
    fn as_at_source(value: &str, named: &str) -> String {
        format!("CAST({value} AS {named})")
    }
    /// `name`, by its name in `functions`, of arguments of `types`; `None` unless it is computed as fusion does.
    fn call(name: &str, types: &[Type], args: &[String]) -> Option<String>;
    /// As `call`, of one over many rows or over a window.
    fn over_rows(name: &str, types: &[Type], args: &[String]) -> Option<Called>;
    /// What it calls the aggregate or window function `name`.
    fn named(name: &str) -> &str {
        name
    }
    /// `\` escapes in `pattern`, or with `plain`, nothing does; `None` where it is not as fusion's.
    fn like(value: &str, pattern: &str, plain: bool) -> Option<String>;
    /// A condition that fails and says `why`, wherever the value of `of` is worked out; `None` where none can.
    fn fails(why: &str, of: &str) -> Option<String>;
    /// `NULL` where `column` is, and an empty text where it is not.
    fn null_or_empty(column: &str) -> String;
    /// A column of the row called `row`, as it is served.
    fn served_column(row: &str, column: &Self::Column) -> String;
    /// The id of the row called `row`.
    fn row_id(row: &str) -> String;
    /// `value`, as `column` takes it.
    fn assigned(value: &str, column: &Self::Column) -> String;

    /// Whether its own `=`, and so its `IN`, `DISTINCT` and `UNION`, takes values of a type for equal that are not.
    /// `compare` and `group_keys` then tell them apart.
    fn pads(_of: &Type) -> bool {
        false
    }

    /// Whether it sorts values of a type as fusion does.
    fn sorts(_of: &Type) -> bool {
        true
    }

    /// What to group by, or partition, for each value of `key` to be apart.
    fn group_keys(key: &str, _of: &Type) -> Vec<String> {
        vec![key.to_owned()]
    }

    fn compare(how: Compare, left: &str, right: &str, _of: [&Type; 2]) -> String {
        let operator = match how {
            Compare::Equal => "=",
            Compare::NotEqual => "<>",
            Compare::Less => "<",
            Compare::LessOrEqual => "<=",
            Compare::Greater => ">",
            Compare::GreaterOrEqual => ">=",
            Compare::Distinct => "IS DISTINCT FROM",
            Compare::NotDistinct => "IS NOT DISTINCT FROM",
        };
        format!("({left} {operator} {right})")
    }

    /// What follows a query, which `is_ordered` if it ends in an `ORDER BY`, to return `count` rows, or all, after the
    /// first `skip`; `None` if it cannot say so for a `count` of 0.
    fn limit(count: Option<u64>, skip: u64, _is_ordered: bool) -> Option<String> {
        let mut sql = count.map(|count| format!(" LIMIT {count}")).unwrap_or_default();
        if skip > 0 {
            sql += &format!(" OFFSET {skip}");
        }
        Some(sql)
    }

    /// What follows a query that is to be run apart from what reads it.
    fn fence() -> &'static str {
        " OFFSET 0"
    }

    /// What follows an `ORDER BY` in a side of a `UNION ALL`, for its rows to come in that order.
    fn in_order() -> &'static str {
        ""
    }

    /// What follows the `AS` of a query that is run once, however often it is read.
    fn once() -> &'static str {
        "MATERIALIZED "
    }

    /// An `ORDER BY` key.
    fn sort_key(expr: &str, descending: bool, nulls_first: bool) -> String {
        let direction = if descending { "DESC" } else { "ASC" };
        let nulls = if nulls_first { "FIRST" } else { "LAST" };
        format!("{expr} {direction} NULLS {nulls}")
    }

    /// Rows, as what follows `FROM`, with their columns called `names`.
    fn values(rows: &[Vec<String>], names: &[String], alias: &str) -> String {
        let rows: Vec<String> = rows.iter().map(|row| format!("({})", row.join(", "))).collect();
        format!("(VALUES {}) AS {alias}({})", rows.join(", "), names.join(", "))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Table<C> {
    pub columns: Vec<C>,
    /// Whether a row has a `ROW_ID`.
    pub row_ids: bool,
}

/// By `(schema, table)`.
pub type Tables<C> = HashMap<(String, String), Table<C>>;

/// A value a statement is given beside its text.
#[derive(Debug)]
pub enum Param<G> {
    /// That of a grant's `$name`.
    Named(String),
    Given(G),
}

pub struct Params<G>(Vec<Param<G>>);

impl<G> Default for Params<G> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<G> Params<G> {
    /// What the statement calls it.
    pub fn push<D: Dialect>(&mut self, param: Param<G>) -> String {
        self.0.push(param);
        D::parameter(self.0.len())
    }

    pub fn into_inner(self) -> Vec<Param<G>> {
        self.0
    }

    /// Of its values, those that are named, as they are; where `G` has none, all of them.
    pub fn clone_named(&self) -> Self {
        let named = self.0.iter().filter_map(|param| match param {
            Param::Named(name) => Some(Param::Named(name.clone())),
            Param::Given(_) => None,
        });
        Self(named.collect())
    }
}

pub struct Query<G> {
    /// Its columns are called `c0, c1, …`.
    pub sql: String,
    pub params: Params<G>,
    pub columns: Vec<Column>,
}

pub fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub fn unsupported<D: Dialect, T>(what: impl Display) -> Result<T, Error> {
    Err(Error::not_implemented(format!("{what} in {}", D::NAME)))
}

/// What a client may read of a database.
pub struct Granting<'a, D: Dialect> {
    pub tables: &'a Tables<D::Column>,
    pub grants: &'a Grants,
}

impl<'a, D: Dialect> Granting<'a, D> {
    fn table(&self, schema: &str, name: &str) -> Option<&'a Table<D::Column>> {
        self.tables.get(&(schema.to_owned(), name.to_owned()))
    }

    /// The columns of a table a client may read.
    fn columns(&self, schema: &str, name: &str) -> Result<Vec<Column>, Error> {
        if let Some(why) = self.grants.why_broken(schema, name) {
            return Err(Error::invalid(why));
        }
        let table = self.table(schema, name).filter(|_| self.grants.get(schema, name, "select").is_some());
        let table = table.ok_or_else(|| Error::refused(format!("the table {:?}", [schema, name])))?;
        Ok(columns::<D>(table))
    }

    /// `plan`, whose tables are named `schema.table`, as SQL.
    pub fn query<G>(&self, plan: &Plan) -> Result<Query<G>, Error> {
        let tables = |schema: &str, name: &str| self.columns(schema, name);
        self.written(Reader::plan(plan, &tables)?, Params::default())
    }

    /// As `query`, one relation, which calls the functions `declared`. Its values are added to `params`.
    pub fn relation<G>(&self, relation: &Rel, declared: &[Declared], params: Params<G>) -> Result<Query<G>, Error> {
        let tables = |schema: &str, name: &str| self.columns(schema, name);
        let relation = Reader::new(declared, &tables).relation(relation)?;
        if let Some(unread) = relation.columns.iter().find_map(|column| column.unread.clone()) {
            return Err(unread.into());
        }
        self.written(relation, params)
    }

    fn written<G>(&self, relation: Relation, mut params: Params<G>) -> Result<Query<G>, Error> {
        let narrows = |(schema, name): &(&str, &str)| {
            self.table(schema, name).is_some_and(|table| table.columns.iter().any(Served::narrows))
        };
        let fence = relation.can_fail() || relation.tables().iter().any(narrows);
        let sql = relation::Renderer::<D, G>::new(self, &mut params, fence).relation(&relation)?;
        Ok(Query { sql, params, columns: relation.columns })
    }
}

/// As a plan may name them.
fn columns<D: Dialect>(table: &Table<D::Column>) -> Vec<Column> {
    let mut columns: Vec<Column> = D::served(&table.columns).iter().map(Column::served).collect();
    if table.row_ids {
        columns.push(Column::new(ROW_ID, Type::Int(Int::I64)));
    }
    columns
}
