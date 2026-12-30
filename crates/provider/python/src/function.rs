//! A database whose tables and RPCs are functions.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use n6k_fusion_common::context::blocking;
use n6k_fusion_common::types::Columns;
use n6k_fusion_protocol::provider::{Error, ErrorKind};
use n6k_fusion_scan::hint::{FilterHint, hints};
use n6k_fusion_scan::{
    Deleter, Expr, Inserter, Merger, Rpc, ScannedRows, Source, SourceTable, Updater, can_have_row_ids,
};

/// Called for each scan of the table, so more than once by a query that joins it to itself; blocking. Returns `columns`
/// only, in that order; `filters` may be used to read less, and the rows are filtered again.
pub trait TableFunction: Send + Sync {
    fn batches(&self, columns: &[String], filters: Vec<FilterHint>) -> Result<ScannedRows, String>;
}

/// `columns` of rows that have more.
pub fn select(batches: Vec<RecordBatch>, columns: &[String]) -> Result<Vec<RecordBatch>, String> {
    batches
        .into_iter()
        .map(|batch| {
            let wanted = columns.iter().map(|c| batch.schema().index_of(c)).collect::<Result<Vec<_>, _>>();
            batch.project(&wanted.map_err(|e| e.to_string())?).map_err(|e| e.to_string())
        })
        .collect()
}

pub struct FunctionTable {
    pub columns: Columns,
    pub primary_keys: Vec<String>,
    pub function: Arc<dyn TableFunction>,
    pub inserter: Option<Arc<dyn Inserter>>,
    pub updater: Option<Arc<dyn Updater>>,
    pub deleter: Option<Arc<dyn Deleter>>,
    pub merger: Option<Arc<dyn Merger>>,
    pub comment: Option<String>,
}

impl FunctionTable {
    fn verbs(&self) -> Vec<String> {
        let takes = [
            ("insert", self.inserter.is_some()),
            ("update", self.updater.is_some()),
            ("delete", self.deleter.is_some()),
        ];
        let takes = takes.into_iter().filter_map(|(verb, takes)| takes.then_some(verb));
        ["select"].into_iter().chain(takes).map(str::to_owned).collect()
    }
}

/// Tables and RPCs made from functions, added at any time.
#[derive(Default)]
pub struct FunctionDatabase {
    tables: RwLock<BTreeMap<(String, String), Arc<FunctionTable>>>,
    rpcs: RwLock<BTreeMap<(String, String), Rpc>>,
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
    pub fn add_table(&self, schema: &str, name: &str, table: FunctionTable) -> Result<(), String> {
        insert_new(&self.tables, schema, name, Arc::new(table))
    }

    pub fn add_rpc(&self, rpc: Rpc) -> Result<(), String> {
        let (schema, name) = (rpc.signature.schema.clone(), rpc.signature.name.clone());
        insert_new(&self.rpcs, &schema, &name, rpc)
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
    map: &RwLock<BTreeMap<(String, String), T>>,
    schema: &str,
    name: &str,
    value: T,
) -> Result<(), String> {
    let mut map = map.write().expect("lock poisoned");
    let key = (schema.to_owned(), name.to_owned());
    if map.contains_key(&key) {
        return Err(format!("{schema}.{name} is already registered"));
    }
    map.insert(key, value);
    Ok(())
}

#[async_trait]
impl Source for FunctionDatabase {
    fn tables(&self) -> Vec<SourceTable> {
        self.tables
            .read()
            .expect("tables lock poisoned")
            .iter()
            .map(|((schema, name), table)| SourceTable {
                schema: schema.clone(),
                name: name.clone(),
                columns: table.columns.clone(),
                primary_keys: table.primary_keys.clone(),
                unique_keys: Vec::new(),
                row_ids: can_have_row_ids(&table.primary_keys, &table.columns),
                verbs: table.verbs(),
                reading_can_fail: false,
                comment: table.comment.clone(),
            })
            .collect()
    }

    async fn scan(
        &self,
        schema: &str,
        table: &str,
        columns: &[String],
        filters: &[Expr],
        _: Option<&Expr>,
    ) -> Result<ScannedRows, Error> {
        let table =
            self.function_table(schema, table).ok_or_else(|| Error::invalid(format!("no table {schema}.{table}")))?;
        let function = Arc::clone(&table.function);
        let hints = hints(filters);
        let wanted = columns.to_vec();
        let scanned = blocking(move || function.batches(&wanted, hints))
            .await
            .map_err(|e| Error::new(ErrorKind::Internal, e.to_string()))?
            .map_err(|e| Error::new(ErrorKind::Upstream, e))?;
        let ScannedRows::Held { batches, shared } = scanned else {
            return Err(Error::new(ErrorKind::Internal, "a table function's rows are held"));
        };
        let all = table.columns.arrow();
        let invalid = |e: arrow::error::ArrowError| Error::new(ErrorKind::Upstream, e.to_string());
        let indices = columns.iter().map(|c| all.index_of(c)).collect::<Result<Vec<_>, _>>().map_err(invalid)?;
        let schema = Arc::new(all.project(&indices).map_err(invalid)?);
        let batches = batches.iter().map(|batch| {
            // Checks the types a function returned against those it declared.
            RecordBatch::try_new(Arc::clone(&schema), batch.columns().to_vec()).map_err(invalid)
        });
        Ok(ScannedRows::Held { batches: batches.collect::<Result<_, _>>()?, shared })
    }

    fn rpcs(&self) -> Vec<Rpc> {
        self.rpcs.read().expect("rpcs lock poisoned").values().cloned().collect()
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
}
