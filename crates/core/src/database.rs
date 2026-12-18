//! A database the server serves under a name: what a client `ATTACH`es.

use std::any::Any;
use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::DataFusionError;
pub use datafusion::logical_expr::Expr;
use datafusion::logical_expr::{LogicalPlan, lit};
use futures::stream::BoxStream;

use crate::context::Context;
use crate::transaction::Transaction;
use crate::types::{Columns, Type};
use crate::write::{Output, Plan, ROW_ID, Rows};

#[derive(Debug, thiserror::Error)]
pub enum DatabaseError {
    #[error("{schema}.{name} is already registered")]
    Duplicate { schema: String, name: String },
    #[error("a database named {0} is already added")]
    AlreadyServed(String),
    #[error("no database named {0} is served")]
    NotServed(String),
}

/// What `TABLES_LIST` and `TABLE_SCHEMA` say about a table.
#[derive(Clone)]
pub struct TableInfo {
    pub schema: String,
    pub name: String,
    pub columns: Columns,
    pub primary_keys: Vec<String>,
    /// The columns of each unique constraint but the primary key.
    pub unique_keys: Vec<Vec<String>>,
    /// Whether its rows have a `ROW_ID`, which is not in `columns`.
    pub row_ids: bool,
    pub verbs: Vec<&'static str>,
}

impl TableInfo {
    /// Its columns, and `ROW_ID` if it has one.
    pub fn readable(&self) -> SchemaRef {
        if !self.row_ids {
            return Arc::clone(self.columns.arrow());
        }
        let mut fields = self.columns.arrow().fields().to_vec();
        fields.push(Arc::new(Field::new(ROW_ID, DataType::Int64, true)));
        Arc::new(Schema::new(fields))
    }
}

/// Called at COMMIT with every row a transaction inserted into the table, in the table's
/// schema; blocking. An error fails the commit.
pub trait Inserter: Send + Sync {
    fn insert(&self, schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String>;
}

/// Called at COMMIT with each UPDATE's rows: the primary key columns, then the `columns` it set, with
/// their new values; blocking. An error fails the commit.
pub trait Updater: Send + Sync {
    fn update(&self, rows: SchemaRef, batches: Vec<RecordBatch>, columns: Vec<String>) -> Result<(), String>;
}

/// Called at COMMIT with each DELETE's primary keys; blocking. An error fails the commit.
pub trait Deleter: Send + Sync {
    fn delete(&self, keys: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String>;
}

/// Called at COMMIT with everything one statement changes: `inserts` as an `Inserter` gets them, `updates` as an
/// `Updater`, `deletes` as a `Deleter`; any may hold no rows. Blocking. An error fails the commit, and must leave
/// nothing changed.
pub trait Merger: Send + Sync {
    fn merge(&self, inserts: Rows, updates: Rows, columns: Vec<String>, deletes: Rows) -> Result<(), String>;
}

/// How what a database is told to write can be undone (docs/objective.md).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Commits {
    /// No transactions: a write is its transaction's only one.
    Alone,
    Transactions,
    TwoPhase,
}

/// The tables and RPCs of a database that cannot be served, as `schema.name`, and why.
pub type Problems = Vec<(String, String)>;

/// A table or RPC that is there, and cannot be served.
#[derive(Clone, Debug, PartialEq)]
pub struct Unservable {
    pub schema: String,
    pub name: String,
    pub is_rpc: bool,
    /// For the server's owner.
    pub why: String,
    /// For clients, who may not see what a grant or a view says.
    pub told: &'static str,
}

impl Unservable {
    pub fn is(&self, schema: &str, name: &str) -> bool {
        self.schema == schema && self.name == name
    }

    /// For clients of what is served as `catalog`.
    pub fn message(&self, catalog: &str) -> String {
        format!("\"{catalog}.{}.{}\" cannot be served: {}", self.schema, self.name, self.told)
    }
}

/// The rows of a table a verb reaches. Filters are over its columns, unqualified.
#[derive(Clone, Debug)]
pub enum Grant {
    No,
    All,
    Where(Expr),
}

impl Grant {
    /// `None` for every row.
    pub fn filter(&self) -> Option<&Expr> {
        static NO_ROW: LazyLock<Expr> = LazyLock::new(|| lit(false));
        match self {
            Grant::Where(filter) => Some(filter),
            Grant::All => None,
            Grant::No => Some(&NO_ROW),
        }
    }

    pub fn given(&self) -> bool {
        !matches!(self, Grant::No)
    }

    /// The rows both reach.
    pub fn and(self, other: Self) -> Self {
        match (self, other) {
            (Grant::No, _) | (_, Grant::No) => Grant::No,
            (Grant::All, rows) | (rows, Grant::All) => rows,
            (Grant::Where(a), Grant::Where(b)) => Grant::Where(a.and(b)),
        }
    }
}

/// An RPC's rows, some at a time, as they are asked for. Dropped, it stops the function.
pub type Answer = BoxStream<'static, Result<Vec<RecordBatch>, String>>;

/// Called once per request with the arguments the client passed, by parameter name.
/// Omitted arguments are absent, so the function's own defaults apply. Its rows are of the schema it gives.
#[async_trait]
pub trait RpcFunction: Send + Sync {
    async fn call(&self, args: Vec<(String, rmpv::Value)>) -> Result<(SchemaRef, Answer), String>;
}

pub struct Param {
    pub name: String,
    /// DuckDB's spelling, e.g. `BIGINT`.
    pub type_name: String,
    /// SQL text of the default, as `duckdb_functions()` shows it; `None` when required.
    pub default: Option<String>,
}

pub struct Rpc {
    pub params: Vec<Param>,
    pub function: Arc<dyn RpcFunction>,
}

#[async_trait]
pub trait Database: Any + Send + Sync {
    fn tables(&self) -> Vec<TableInfo>;

    /// The plan of one of its `tables` that is a view (`view::Viewed`), over tables that need not be among them.
    fn view(&self, _schema: &str, _name: &str) -> Option<Result<LogicalPlan, DataFusionError>> {
        None
    }

    /// What of it cannot be served. One that clients knew of is among its `tables` too.
    fn unservable(&self) -> Vec<Unservable> {
        Vec::new()
    }

    /// Why no one can ever `verb` a table, whatever is granted.
    fn refuses(&self, _schema: &str, _table: &str, _verb: &str) -> Option<String> {
        None
    }

    /// Whether a row of a table can fail to be read, for what it holds.
    fn reading_can_fail(&self, _schema: &str, _table: &str) -> bool {
        false
    }

    /// Whether `execute` can run `read`, whose tables are all this database's. On a no, the server asks of its
    /// parts and does the rest itself; a scan on its own is always a yes.
    fn can_run(&self, read: &LogicalPlan) -> bool;

    fn commits(&self) -> Commits;

    /// Its part of a client transaction. `single_read`: it will run one read, and not be committed.
    async fn begin(&self, single_read: bool) -> Result<Arc<dyn Transaction>, DataFusionError>;

    /// `transaction` may have been begun by the database this one has replaced.
    async fn execute(&self, transaction: Arc<dyn Transaction>, plan: Plan) -> Result<Output, DataFusionError>;

    /// This database as it is now, where it is kept elsewhere and may have changed; `None` where it is not. A transaction
    /// begun by this one goes on in that one.
    async fn reopened(&self) -> Result<Option<(Arc<dyn Database>, Problems)>, String> {
        Ok(None)
    }

    /// What a client may do with a table: the rows `verb` reaches.
    fn grant(&self, _schema: &str, _table: &str, _verb: &str) -> Grant {
        Grant::All
    }

    /// And what the rows `verb` writes must be.
    fn write_policy(&self, _schema: &str, _table: &str, _verb: &str) -> Grant {
        Grant::All
    }

    fn rpcs(&self) -> Vec<(String, String, Arc<Rpc>)> {
        Vec::new()
    }

    /// This database for one connection, given its `context`: `None` when the context changes
    /// nothing. An error refuses the connection's `OPEN` or, where this replaces a database it has open,
    /// its later statements and requests.
    fn bind(&self, _context: &Context) -> Result<Option<Arc<dyn Database>>, Unbound> {
        Ok(None)
    }

    /// Whether a client may push `name(args)` to this database (`HAS_FUNCTION`).
    fn has_function(&self, _name: &str, _args: &[Type]) -> bool {
        false
    }

    fn schemas(&self) -> Vec<String> {
        let mut schemas: Vec<String> =
            self.tables().into_iter().map(|t| t.schema).chain(self.rpcs().into_iter().map(|(s, _, _)| s)).collect();
        schemas.sort_unstable();
        schemas.dedup();
        if schemas.is_empty() {
            schemas.push("main".to_owned());
        }
        schemas
    }

    fn table(&self, schema: &str, name: &str) -> Option<TableInfo> {
        self.tables().into_iter().find(|t| t.schema == schema && t.name == name)
    }

    fn rpc(&self, schema: &str, name: &str) -> Option<Arc<Rpc>> {
        self.rpcs().into_iter().find(|(s, n, _)| s == schema && n == name).map(|(_, _, r)| r)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filter_of_nothing_granted_keeps_no_row() {
        assert_eq!(Grant::All.filter(), None);
        assert_eq!(Grant::No.filter(), Some(&lit(false)));
    }
}

/// Why a database is not for a connection: what the client is told, and the host's log, which may say more.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unbound {
    pub told: String,
    pub logged: String,
}

impl From<String> for Unbound {
    fn from(said: String) -> Self {
        Self { told: said.clone(), logged: said }
    }
}

impl Unbound {
    /// As said of `what`: `what`, then this.
    pub fn of(self, what: &str) -> Self {
        Self { told: format!("{what} {}", self.told), logged: format!("{what} {}", self.logged) }
    }
}
