//! A database whose tables and RPCs are functions.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::memory::MemTable;
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::TableType;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::ExecutionPlan;

use n6k_fusion_core::context::blocking;
use n6k_fusion_core::database::{Database, DatabaseError, Deleter, Inserter, Rpc, TableInfo, Updater};
use n6k_fusion_core::functions;
use n6k_fusion_core::transaction::Transactions;

/// Called for each scan of the table, so more than once by a query that joins it to itself; blocking.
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
        functions::has_function(name, args)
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
        let batches = blocking(move || function.batches())
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .map_err(DataFusionError::Execution)?;
        MemTable::try_new(Arc::clone(&self.schema), vec![batches])?
            .scan(state, projection, filters, limit)
            .await
    }
}
