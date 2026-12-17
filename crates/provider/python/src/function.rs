//! A database whose tables and RPCs are functions.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::Expr;

use n6k_fusion_core::context::blocking;
use n6k_fusion_core::database::{DatabaseError, Deleter, Inserter, Merger, Rpc, TableInfo, Updater};
use n6k_fusion_core::functions;
use n6k_fusion_core::store::{ScannedRows, Store, can_have_row_ids};
use n6k_fusion_core::types::Type;

/// Called for each scan of the table, so more than once by a query that joins it to itself; blocking.
pub trait TableFunction: Send + Sync {
    fn batches(&self) -> Result<ScannedRows, String>;
}

pub struct FunctionTable {
    pub schema_ipc: Vec<u8>,
    pub schema: SchemaRef,
    pub primary_keys: Vec<String>,
    pub function: Arc<dyn TableFunction>,
    pub inserter: Option<Arc<dyn Inserter>>,
    pub updater: Option<Arc<dyn Updater>>,
    pub deleter: Option<Arc<dyn Deleter>>,
    pub merger: Option<Arc<dyn Merger>>,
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

impl Clone for FunctionDatabase {
    fn clone(&self) -> Self {
        Self {
            tables: RwLock::new(self.tables.read().expect("tables lock poisoned").clone()),
            rpcs: RwLock::new(self.rpcs.read().expect("rpcs lock poisoned").clone()),
        }
    }
}

impl FunctionDatabase {
    pub fn add_table(&self, schema: &str, name: &str, table: FunctionTable) -> Result<(), DatabaseError> {
        insert_new(&self.tables, schema, name, Arc::new(table))
    }

    pub fn add_rpc(&self, schema: &str, name: &str, rpc: Rpc) -> Result<(), DatabaseError> {
        insert_new(&self.rpcs, schema, name, Arc::new(rpc))
    }

    pub fn remove_table(&self, schema: &str, name: &str) {
        self.tables.write().expect("tables lock poisoned").remove(&(schema.to_owned(), name.to_owned()));
    }

    pub fn has_rpc(&self, schema: &str, name: &str) -> bool {
        self.rpcs.read().expect("rpcs lock poisoned").contains_key(&(schema.to_owned(), name.to_owned()))
    }

    fn function_table(&self, schema: &str, name: &str) -> Option<Arc<FunctionTable>> {
        self.tables.read().expect("tables lock poisoned").get(&(schema.to_owned(), name.to_owned())).cloned()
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
        return Err(DatabaseError::Duplicate { schema: schema.to_owned(), name: name.to_owned() });
    }
    map.insert(key, value);
    Ok(())
}

#[async_trait]
impl Store for FunctionDatabase {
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
                unique_keys: Vec::new(),
                row_ids: can_have_row_ids(&table.primary_keys, &table.schema),
                verbs: table.verbs(),
            })
            .collect()
    }

    async fn scan(&self, schema: &str, table: &str, columns: &[String], _: &[Expr]) -> Result<ScannedRows> {
        let table = self
            .function_table(schema, table)
            .ok_or_else(|| DataFusionError::Plan(format!("no table {schema}.{table}")))?;
        let function = Arc::clone(&table.function);
        let ScannedRows { batches, shared } = blocking(move || function.batches())
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .map_err(DataFusionError::Execution)?;
        let batches = batches.iter().map(|batch| {
            // Checks the types a function returned against those it declared.
            let batch = RecordBatch::try_new(Arc::clone(&table.schema), batch.columns().to_vec())?;
            let wanted = columns.iter().map(|c| table.schema.index_of(c)).collect::<Result<Vec<_>, _>>()?;
            Ok(batch.project(&wanted)?)
        });
        Ok(ScannedRows { batches: batches.collect::<Result<_>>()?, shared })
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

    fn merger(&self, schema: &str, table: &str) -> Option<Arc<dyn Merger>> {
        self.function_table(schema, table)?.merger.clone()
    }

    fn has_function(&self, name: &str, args: &[Type]) -> bool {
        functions::has_function(name, args)
    }
}
