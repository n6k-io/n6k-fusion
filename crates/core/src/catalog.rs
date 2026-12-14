use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("table {schema}.{name} is already registered")]
    Duplicate { schema: String, name: String },
}

/// Called once per query that reads the table; blocking.
pub trait Source: Send + Sync {
    fn batches(&self) -> Result<Vec<RecordBatch>, String>;
}

/// Called at COMMIT with every row a transaction inserted into the table, in the table's
/// schema; blocking. An error fails the commit.
pub trait Inserter: Send + Sync {
    fn insert(&self, schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String>;
}

pub struct Table {
    pub schema_ipc: Vec<u8>,
    pub schema: SchemaRef,
    pub primary_keys: Vec<String>,
    pub source: Arc<dyn Source>,
    pub inserter: Option<Arc<dyn Inserter>>,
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

#[derive(Default)]
pub struct Catalog {
    tables: BTreeMap<(String, String), Table>,
    rpcs: BTreeMap<(String, String), Rpc>,
}

impl Catalog {
    pub fn add_rpc(&mut self, schema: &str, name: &str, rpc: Rpc) -> Result<(), CatalogError> {
        let key = (schema.to_owned(), name.to_owned());
        if self.rpcs.contains_key(&key) {
            return Err(CatalogError::Duplicate {
                schema: schema.to_owned(),
                name: name.to_owned(),
            });
        }
        self.rpcs.insert(key, rpc);
        Ok(())
    }

    pub fn rpc(&self, schema: &str, name: &str) -> Option<&Rpc> {
        self.rpcs.get(&(schema.to_owned(), name.to_owned()))
    }

    pub fn rpcs(&self) -> impl Iterator<Item = (&str, &str, &Rpc)> {
        self.rpcs.iter().map(|((s, n), r)| (s.as_str(), n.as_str(), r))
    }

    pub fn add_table(&mut self, schema: &str, name: &str, table: Table) -> Result<(), CatalogError> {
        let key = (schema.to_owned(), name.to_owned());
        if self.tables.contains_key(&key) {
            return Err(CatalogError::Duplicate {
                schema: schema.to_owned(),
                name: name.to_owned(),
            });
        }
        self.tables.insert(key, table);
        Ok(())
    }

    pub fn table(&self, schema: &str, name: &str) -> Option<&Table> {
        self.tables.get(&(schema.to_owned(), name.to_owned()))
    }

    pub fn tables(&self) -> impl Iterator<Item = (&str, &str, &Table)> {
        self.tables.iter().map(|((s, n), t)| (s.as_str(), n.as_str(), t))
    }

    pub fn schemas(&self) -> Vec<&str> {
        let mut schemas: Vec<&str> = self.tables.keys().chain(self.rpcs.keys()).map(|(s, _)| s.as_str()).collect();
        schemas.sort_unstable();
        schemas.dedup();
        if schemas.is_empty() {
            schemas.push("main");
        }
        schemas
    }
}
