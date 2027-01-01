//! A provider, in the protocol's terms alone: plans are Substrait, and rows are Arrow.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use futures_core::Stream;
use substrait::proto;

use crate::extension;
use crate::limits::DatabaseLimits;

/// The named values a host gives a connection at login. No message carries them.
pub type Context = BTreeMap<String, rmpv::Value>;

/// The tables and RPCs that cannot be served, as `schema.name`, and why.
pub type Problems = Vec<(String, String)>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    Constraint,
    /// The transaction cannot go on, e.g. it conflicts with another.
    Transaction,
    /// A grant does not allow it, or no client may ask it.
    Permission,
    NotImplemented,
    /// What a database is kept in cannot be reached. Its message does not say which database: `Unavailable` does.
    Down,
    /// As `Down`, and says which.
    Unavailable,
    /// What a database fusion reads from said, which fusion passes on.
    Upstream,
    /// The plan does not make sense.
    Invalid,
    /// More memory than its client may use.
    Exhausted,
    /// A limit of the host's: those that share it leave no room now, or it ran for too long.
    Limited,
    /// A value that is not one of the type it is cast to.
    Conversion,
    OutOfRange,
    /// A bug. Its message is for the client, and the log says more.
    Internal,
    Other,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct Error {
    pub kind: ErrorKind,
    pub message: String,
}

impl Error {
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self { kind, message: message.into() }
    }

    pub fn refused(what: impl std::fmt::Display) -> Self {
        Self::new(ErrorKind::Permission, format!("n6k-fusion refuses {what}"))
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Invalid, message)
    }

    pub fn not_implemented(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::NotImplemented, message)
    }
}

pub type Batches = Pin<Box<dyn Stream<Item = Result<RecordBatch, Error>> + Send>>;

/// Rows, and their schema even where there are none.
pub struct Rows {
    pub schema: SchemaRef,
    pub batches: Batches,
}

/// A `BIGINT` column of the tables that have `row_ids`, which a client names a row by for the rest of its transaction.
pub const ROW_ID: &str = "rowid";
/// The last column of what a MERGE returns: `INSERT`, `UPDATE` or `DELETE`.
pub const MERGE_ACTION: &str = "merge_action";

pub type Write = extension::Write<proto::Expression, proto::Type>;

pub type Declared = proto::extensions::SimpleExtensionDeclaration;

/// A write to one table.
pub struct Change {
    /// Its expressions are over the columns of its table it names, then its source's.
    pub write: Write,
    /// The functions its expressions and its source call.
    pub declared: Vec<Declared>,
    pub source: Option<Source>,
    /// It is of one statement with the change before it, of the same table: a MERGE whose values the client works out
    /// comes as a change for each clause. They change different rows.
    pub continues: bool,
    /// Another change of the same statement comes after it.
    pub more: bool,
}

pub enum Source {
    /// A read of the provider's own, which it supports.
    Plan(Box<proto::Rel>),
    /// Its columns are named by their places.
    Rows(Rows),
}

pub enum Written {
    Count(u64),
    /// Each row written, whole, of a write that returns them; for a MERGE, then `MERGE_ACTION`. A DELETE's are as they
    /// were.
    Rows(Rows),
}

/// How what a provider is told to write can be undone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Commits {
    /// No transactions: a write is its transaction's only one, and a read does not see it.
    Alone,
    Transactions,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Param {
    pub name: String,
    /// DuckDB's spelling, e.g. `BIGINT`.
    pub type_name: String,
    /// SQL text of the default; `None` when required.
    pub default: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RpcSignature {
    pub schema: String,
    pub name: String,
    pub params: Vec<Param>,
    pub comment: Option<String>,
}

#[derive(Clone, Debug)]
pub struct Table {
    /// `None`: the provider's own. A provider of providers names each of theirs.
    pub catalog: Option<String>,
    pub schema: String,
    pub name: String,
    /// A type Arrow lacks is labelled in its field's metadata.
    pub columns: SchemaRef,
    pub primary_keys: Vec<String>,
    /// The columns of each unique constraint but the primary key.
    pub unique_keys: Vec<Vec<String>>,
    /// Whether its rows have a `ROW_ID`, which is not in `columns`.
    pub row_ids: bool,
    pub verbs: Vec<String>,
    /// Whether reading a row can fail for the value it holds, whose error could tell of a row a grant hides.
    pub reading_can_fail: bool,
    /// Of the verbs it can never do, why.
    pub refused: Vec<(String, String)>,
    pub comment: Option<String>,
    /// Of the columns that have one.
    pub column_comments: BTreeMap<String, String>,
}

/// A table or RPC that is there, and cannot be served.
#[derive(Clone, Debug, PartialEq)]
pub struct Unservable {
    pub schema: String,
    pub name: String,
    pub is_rpc: bool,
    /// For the server's owner.
    pub why: String,
    /// For clients, who may not see what a grant says.
    pub told: String,
}

/// What is granted of one table or RPC, or of all that have no entry of their own.
#[derive(Clone, Debug)]
pub struct GrantSpec {
    /// `(schema, name)`; `None` for all.
    pub on: Option<(String, String)>,
    /// None of them is an entry too: nothing is granted, whatever all are.
    pub verbs: Vec<VerbSpec>,
}

/// `filter` is of the rows the verb reaches, and `check` of what those it writes must be; `None` for every row. An
/// `insert` has only a check, and `select` and `delete` only a filter: theirs are the same. A `call` has neither.
#[derive(Clone, Debug)]
pub struct VerbSpec {
    pub verb: String,
    pub filter: Option<String>,
    pub check: Option<String>,
}

impl GrantSpec {
    /// Of which `filter` is the check too.
    pub fn new(schema: &str, name: &str, verb: &str, filter: Option<&str>) -> Self {
        Self { on: Some((schema.to_owned(), name.to_owned())), ..Self::everything(verb, filter) }
    }

    pub fn everything(verb: &str, filter: Option<&str>) -> Self {
        let filter = filter.map(str::to_owned);
        Self { on: None, verbs: vec![VerbSpec { verb: verb.to_owned(), check: filter.clone(), filter }] }
    }

    pub fn nothing(schema: &str, name: &str) -> Self {
        Self { on: Some((schema.to_owned(), name.to_owned())), verbs: Vec::new() }
    }
}

/// Why a provider cannot be bound to a connection.
#[derive(Clone, Debug)]
pub struct Unbound {
    /// For the client.
    pub told: String,
    /// For the server's owner.
    pub logged: String,
}

/// What `SUPPORTS` asks.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Supports {
    pub relations: Vec<String>,
    /// By Substrait's name; one called by a compound name (`add:i64_i64`) is asked by it, and answered by its bare name.
    pub functions: Vec<String>,
    /// By DuckDB's name.
    pub types: Vec<String>,
}

/// One answer for each of what `Supports` asked, in order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Supported {
    pub relations: Vec<bool>,
    pub functions: Vec<bool>,
    pub types: Vec<bool>,
}

#[async_trait]
pub trait Provider: Send + Sync {
    /// Those some verb of is granted.
    fn tables(&self) -> Vec<Table>;

    fn unservable(&self) -> Vec<Unservable>;

    /// Replaces its grants while it runs, for those bound to a connection too; what of them does not fit its tables.
    /// Nothing is granted before. An error leaves those it had.
    async fn set_grants(&self, grants: Vec<GrantSpec>) -> Result<Problems, Error>;

    /// Those granted.
    fn rpcs(&self) -> Vec<RpcSignature>;

    async fn supports(&self, asked: &Supports) -> Supported;

    fn commits(&self) -> Commits;

    /// What statements on it are held to, by whoever runs them. One that is over others has theirs.
    fn limits(&self) -> Vec<Arc<DatabaseLimits>>;

    /// This provider for one connection, its grants' `$name`s from `context`; `None` where it changes nothing.
    fn bind(&self, context: &Context) -> Result<Option<Arc<dyn Provider>>, Unbound>;

    /// This provider as it is now, where it is kept elsewhere and may have changed; `None` where it is not. It has the
    /// grants this has, but for those that no longer fit.
    async fn reopened(&self) -> Result<Option<(Arc<dyn Provider>, Problems)>, Error>;

    /// `single_read`: it will run one read, and not be committed.
    async fn begin(&self, single_read: bool) -> Result<Box<dyn Transaction>, Error>;
}

#[async_trait]
pub trait Transaction: Send {
    /// The rows of a plan of one relation. They may be read while another plan is.
    async fn read(&mut self, plan: proto::Plan) -> Result<Rows, Error>;

    async fn write(&mut self, change: Change) -> Result<Written, Error>;

    /// Arguments left out are for the RPC to fill in.
    async fn call(&mut self, schema: &str, name: &str, args: Vec<(String, rmpv::Value)>) -> Result<Rows, Error>;

    async fn commit(self: Box<Self>) -> Result<(), Error>;

    async fn rollback(self: Box<Self>);
}
