//! A database the server serves under a name: what a client `ATTACH`es.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::error::DataFusionError;
pub use datafusion::logical_expr::Expr;

use crate::context::Context;
use crate::transaction::Transactions;

#[derive(Debug, thiserror::Error)]
pub enum DatabaseError {
    #[error("{schema}.{name} is already registered")]
    Duplicate { schema: String, name: String },
    #[error("a database named {0} is already added")]
    Served(String),
}

/// What `TABLES_LIST` and `TABLE_SCHEMA` say about a table.
#[derive(Clone)]
pub struct TableInfo {
    pub schema: String,
    pub name: String,
    pub arrow_schema: SchemaRef,
    pub schema_ipc: Vec<u8>,
    pub primary_keys: Vec<String>,
    pub verbs: Vec<&'static str>,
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

/// Writes that run with their statement, in the client's transaction, rather than at COMMIT.
#[async_trait]
pub trait DirectWriter: Send + Sync {
    /// Inserts `batches`, which hold only the columns the statement sets. The rows inserted, or `None`
    /// if one, as stored, breaks `policy`: the transaction must then not commit.
    async fn insert(
        &self,
        transactions: &Transactions,
        batches: &[RecordBatch],
        policy: Option<&Expr>,
    ) -> Result<Option<usize>, DataFusionError>;

    /// Sets columns to expressions over the old row, in those of the `reachable` rows that meet the
    /// client's `condition`. Returns as `insert` does.
    async fn update(
        &self,
        transactions: &Transactions,
        set: &[(String, Expr)],
        condition: Option<&Expr>,
        reachable: &[Expr],
        policy: Option<&Expr>,
    ) -> Result<Option<usize>, DataFusionError>;

    /// Deletes those of the `reachable` rows that meet the client's `condition`.
    async fn delete(
        &self,
        transactions: &Transactions,
        condition: Option<&Expr>,
        reachable: &[Expr],
    ) -> Result<usize, DataFusionError>;
}

/// Called once per request with the arguments the client passed, by parameter name; blocking.
/// Omitted arguments are absent, so the function's own defaults apply.
pub trait RpcFunction: Send + Sync {
    fn call(&self, args: Vec<(String, rmpv::Value)>) -> Result<Vec<RecordBatch>, String>;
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
    pub returns: SchemaRef,
    pub function: Arc<dyn RpcFunction>,
}

pub trait Database: Send + Sync {
    fn tables(&self) -> Vec<TableInfo>;

    /// For reads: what DataFusion scans. `transactions` are the client transaction's, absent for a
    /// statement alone in its own.
    fn table_provider(
        &self,
        schema: &str,
        table: &str,
        transactions: Option<&Transactions>,
    ) -> Option<Arc<dyn TableProvider>>;

    /// `table_provider` with only the rows that meet `visible`, where the database itself keeps the
    /// others from what a client's expressions can tell; `None` where it does not.
    fn visible_provider(
        &self,
        _schema: &str,
        _table: &str,
        _transactions: Option<&Transactions>,
        _visible: &Expr,
    ) -> Option<Arc<dyn TableProvider>> {
        None
    }

    /// Whether its writes run in the client's transaction, which can undo them.
    fn transactional(&self) -> bool {
        false
    }

    fn rpcs(&self) -> Vec<(String, String, Arc<Rpc>)> {
        Vec::new()
    }

    fn inserter(&self, _schema: &str, _table: &str) -> Option<Arc<dyn Inserter>> {
        None
    }

    fn updater(&self, _schema: &str, _table: &str) -> Option<Arc<dyn Updater>> {
        None
    }

    fn deleter(&self, _schema: &str, _table: &str) -> Option<Arc<dyn Deleter>> {
        None
    }

    /// For a table whose writes run directly; the others' go to `inserter`, `updater` and `deleter`.
    fn direct_writer(&self, _schema: &str, _table: &str, _verb: &str) -> Option<Arc<dyn DirectWriter>> {
        None
    }

    /// The filter on the rows `verb` (any of the four) may read or write. `None` is no filter, not permission:
    /// it is also the answer for a verb that is not granted.
    fn write_filter(&self, _schema: &str, _table: &str, _verb: &str) -> Option<Expr> {
        None
    }

    /// Whether rows an INSERT or UPDATE (`verb`) would write, whole and in the table's schema, may be
    /// written; an error fails the statement. Not asked of a `DirectWriter`'s writes: it is given their
    /// `write_filter` to check.
    fn check_write(&self, _schema: &str, _table: &str, _verb: &str, _rows: &[RecordBatch]) -> Result<(), String> {
        Ok(())
    }

    /// This database for one connection, given its `context`: `None` when the context changes
    /// nothing. An error refuses the connection's `OPEN` or, where this replaces a database it has open,
    /// its later statements and requests.
    fn bind(&self, _context: &Context) -> Result<Option<Arc<dyn Database>>, String> {
        Ok(None)
    }

    /// Whether a client may push `name(args)` to this database (`HAS_FUNCTION`).
    fn has_function(&self, _name: &str, _args: &[String]) -> bool {
        false
    }

    fn schemas(&self) -> Vec<String> {
        let mut schemas: Vec<String> = self
            .tables()
            .into_iter()
            .map(|t| t.schema)
            .chain(self.rpcs().into_iter().map(|(s, _, _)| s))
            .collect();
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
