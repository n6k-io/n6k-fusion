//! A database the server serves under a name: what a client `ATTACH`es.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::memory::MemTable;
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::TableType;
use datafusion::error::DataFusionError;
pub use datafusion::logical_expr::Expr;
use datafusion::physical_plan::ExecutionPlan;

use crate::postgres_transaction::Transactions;

#[derive(Debug, thiserror::Error)]
pub enum DatabaseError {
    #[error("{schema}.{name} is already registered")]
    Duplicate { schema: String, name: String },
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

/// The server's databases by the name a client's `OPEN` names.
pub type Databases = Arc<RwLock<BTreeMap<String, Arc<dyn Database>>>>;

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

    /// The rows an UPDATE or DELETE (`verb`) may reach, beyond those a read reaches; `None` for all.
    fn write_filter(&self, _schema: &str, _table: &str, _verb: &str) -> Option<Expr> {
        None
    }

    /// Whether rows an INSERT or UPDATE (`verb`) would write, whole and in the table's schema, may be
    /// written; an error fails the statement.
    fn check_write(&self, _schema: &str, _table: &str, _verb: &str, _rows: &[RecordBatch]) -> Result<(), String> {
        Ok(())
    }

    /// This database for one connection, given its `context`: `None` when the context changes
    /// nothing. An error refuses the connection's `OPEN`.
    fn bind(&self, _context: &crate::context::Context) -> Result<Option<Arc<dyn Database>>, String> {
        Ok(None)
    }

    /// Whether this database computes `name(args)` as DuckDB would (`HAS_FUNCTION`).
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

/// Called once per query that reads the table; blocking.
pub trait TableFunction: Send + Sync {
    fn batches(&self) -> Result<Vec<RecordBatch>, String>;
}

pub struct FunctionTable {
    pub schema_ipc: Vec<u8>,
    pub schema: SchemaRef,
    pub primary_keys: Vec<String>,
    pub function: Arc<dyn TableFunction>,
    pub inserter: Option<Arc<dyn Inserter>>,
    pub updater: Option<Arc<dyn Updater>>,
    pub deleter: Option<Arc<dyn Deleter>>,
}

impl FunctionTable {
    fn verbs(&self) -> Vec<&'static str> {
        let mut verbs = vec!["select"];
        if self.inserter.is_some() {
            verbs.push("insert");
        }
        if self.updater.is_some() {
            verbs.push("update");
        }
        if self.deleter.is_some() {
            verbs.push("delete");
        }
        verbs
    }
}

/// Tables and RPCs made from functions, added at any time.
#[derive(Default)]
pub struct FunctionDatabase {
    tables: RwLock<BTreeMap<(String, String), Arc<FunctionTable>>>,
    rpcs: RwLock<BTreeMap<(String, String), Arc<Rpc>>>,
}

impl FunctionDatabase {
    pub fn add_table(&self, schema: &str, name: &str, table: FunctionTable) -> Result<(), DatabaseError> {
        insert_new(&self.tables, schema, name, Arc::new(table))
    }

    pub fn add_rpc(&self, schema: &str, name: &str, rpc: Rpc) -> Result<(), DatabaseError> {
        insert_new(&self.rpcs, schema, name, Arc::new(rpc))
    }

    fn function_table(&self, schema: &str, name: &str) -> Option<Arc<FunctionTable>> {
        self.tables
            .read()
            .expect("tables lock poisoned")
            .get(&(schema.to_owned(), name.to_owned()))
            .cloned()
    }
}

fn insert_new<T>(
    map: &RwLock<BTreeMap<(String, String), Arc<T>>>,
    schema: &str,
    name: &str,
    value: Arc<T>,
) -> Result<(), DatabaseError> {
    let mut map = map.write().expect("lock poisoned");
    let key = (schema.to_owned(), name.to_owned());
    if map.contains_key(&key) {
        return Err(DatabaseError::Duplicate {
            schema: schema.to_owned(),
            name: name.to_owned(),
        });
    }
    map.insert(key, value);
    Ok(())
}

impl Database for FunctionDatabase {
    fn tables(&self) -> Vec<TableInfo> {
        self.tables
            .read()
            .expect("tables lock poisoned")
            .iter()
            .map(|((schema, name), table)| TableInfo {
                schema: schema.clone(),
                name: name.clone(),
                arrow_schema: Arc::clone(&table.schema),
                schema_ipc: table.schema_ipc.clone(),
                primary_keys: table.primary_keys.clone(),
                verbs: table.verbs(),
            })
            .collect()
    }

    fn table_provider(&self, schema: &str, table: &str, _: Option<&Transactions>) -> Option<Arc<dyn TableProvider>> {
        let table = self.function_table(schema, table)?;
        Some(Arc::new(FunctionTableProvider {
            schema: Arc::clone(&table.schema),
            function: Arc::clone(&table.function),
        }))
    }

    fn rpcs(&self) -> Vec<(String, String, Arc<Rpc>)> {
        self.rpcs
            .read()
            .expect("rpcs lock poisoned")
            .iter()
            .map(|((s, n), r)| (s.clone(), n.clone(), Arc::clone(r)))
            .collect()
    }

    fn inserter(&self, schema: &str, table: &str) -> Option<Arc<dyn Inserter>> {
        self.function_table(schema, table)?.inserter.clone()
    }

    fn updater(&self, schema: &str, table: &str) -> Option<Arc<dyn Updater>> {
        self.function_table(schema, table)?.updater.clone()
    }

    fn deleter(&self, schema: &str, table: &str) -> Option<Arc<dyn Deleter>> {
        self.function_table(schema, table)?.deleter.clone()
    }

    fn has_function(&self, name: &str, args: &[String]) -> bool {
        crate::functions::has_function(name, args)
    }
}

struct FunctionTableProvider {
    schema: SchemaRef,
    function: Arc<dyn TableFunction>,
}

impl std::fmt::Debug for FunctionTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FunctionTableProvider").field("schema", &self.schema).finish_non_exhaustive()
    }
}

#[async_trait]
impl TableProvider for FunctionTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let function = Arc::clone(&self.function);
        let batches = crate::context::blocking(move || function.batches())
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .map_err(DataFusionError::Execution)?;
        MemTable::try_new(Arc::clone(&self.schema), vec![batches])?
            .scan(state, projection, filters, limit)
            .await
    }
}
