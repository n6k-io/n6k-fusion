//! A database backed by an upstream SQL server (Postgres): only the tables its grants name are opened, so nothing else in the upstream is reachable.

mod connector;
mod sql;
mod transaction;
mod types;
mod write;

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

use n6k_fusion_core::database::{Commits, Database, TableInfo};
use n6k_fusion_core::transaction::Transaction as Part;
use n6k_fusion_core::write::{Output, Plan, ROW_ID};
use crate::connector::Connector;
use crate::sql::to_sql;
use crate::transaction::{Transaction, stream};
use crate::types::{Tables, arrow_schema, columns, keys, row_ids};
use crate::write::Writer;

const VERBS: &[&str] = &["select", "insert", "update", "delete"];

pub struct SqlDatabase {
    tables: Vec<TableInfo>,
    connector: Arc<Connector>,
    described: Arc<Tables>,
}

impl SqlDatabase {
    /// Connects and opens `tables` (`(schema, table)`); `params` are `Connector`'s.
    pub async fn postgres(params: HashMap<String, String>, tables: Vec<(String, String)>) -> Result<Self, String> {
        let connector = Arc::new(Connector::new(params).await.map_err(|e| e.to_string())?);
        let (opened, mut missing) = Self::open(connector, tables).await?;
        missing.pop().map_or(Ok(opened), Err)
    }

    /// This database with `tables` as they are now, and what keeps any from being opened. Transactions open
    /// on this one go on in that one.
    pub async fn reopened(&self, tables: Vec<(String, String)>) -> Result<(Self, Vec<String>), String> {
        Self::open(Arc::clone(&self.connector), tables).await
    }

    async fn open(
        connector: Arc<Connector>,
        mut tables: Vec<(String, String)>,
    ) -> Result<(Self, Vec<String>), String> {
        let mut described = Tables::new();
        let mut missing = Vec::new();
        let mut keyed = HashMap::new();
        {
            let connection = connector.pooled().await.map_err(|e| e.to_string())?;
            for (schema, name) in &tables {
                let columns = columns(&connection.conn, schema, name)
                    .await
                    .map_err(|e| format!("{schema}.{name}: {e}"))?;
                let found = keys(&connection.conn, schema, name).await.map_err(|e| format!("{schema}.{name}: {e}"))?;
                let ids = row_ids(&connection.conn, schema, name).await.map_err(|e| format!("{schema}.{name}: {e}"))?;
                keyed.insert((schema.clone(), name.clone()), (found, ids));
                match columns {
                    Some(columns) => drop(described.insert((schema.clone(), name.clone()), columns)),
                    None => missing.push(format!("{schema}.{name}: no such table, or it has no columns")),
                }
            }
        }
        tables.retain(|table| described.contains_key(table));
        let described = Arc::new(described);
        let mut infos = Vec::new();
        for (schema, name) in tables {
            let arrow_schema = arrow_schema(&described[&(schema.clone(), name.clone())]);
            let mut writer = StreamWriter::try_new(Vec::new(), &arrow_schema).map_err(|e| e.to_string())?;
            let schema_ipc = std::mem::take(writer.get_mut());
            let ((primary_keys, unique_keys), ids) = keyed.remove(&(schema.clone(), name.clone())).unwrap_or_default();
            let row_ids = ids && !arrow_schema.fields().iter().any(|f| f.name().eq_ignore_ascii_case(ROW_ID));
            infos.push(TableInfo {
                schema,
                name,
                arrow_schema,
                schema_ipc,
                primary_keys,
                unique_keys,
                row_ids,
                verbs: VERBS.to_vec(),
            });
        }
        Ok((Self { tables: infos, connector, described }, missing))
    }
}

#[async_trait]
impl Database for SqlDatabase {
    fn tables(&self) -> Vec<TableInfo> {
        self.tables.clone()
    }

    fn can_run(&self, read: &LogicalPlan) -> bool {
        // Why a scan cannot be written is for `execute` to say.
        matches!(read, LogicalPlan::TableScan(_)) || to_sql(read, &self.described).is_ok()
    }

    fn commits(&self) -> Commits {
        Commits::Transactions
    }

    async fn begin(&self, single_read: bool) -> Result<Arc<dyn Part>, DataFusionError> {
        Ok(Arc::new(Transaction::new(&self.connector, single_read)))
    }

    async fn execute(&self, transaction: Arc<dyn Part>, plan: Plan) -> Result<Output, DataFusionError> {
        let transaction: Arc<dyn Any + Send + Sync> = transaction;
        let transaction = transaction
            .downcast::<Transaction>()
            .map_err(|_| DataFusionError::Internal("another database's transaction".to_owned()))?;
        match plan {
            Plan::Read(plan) => {
                let schema = Arc::new(plan.schema().as_arrow().clone());
                let sql = to_sql(&plan, &self.described)?;
                let rows = stream(transaction, sql, Arc::clone(&schema), Arc::clone(&self.described));
                Ok(Output::Rows(Box::pin(RecordBatchStreamAdapter::new(schema, rows))))
            }
            Plan::Write(mut write) => {
                let source = write.source.take();
                Writer::new(&self.described, &write, source)?.run(&transaction).await
            }
        }
    }

    fn has_function(&self, name: &str, args: &[String]) -> bool {
        n6k_fusion_core::functions::has_function(name, args)
    }
}
