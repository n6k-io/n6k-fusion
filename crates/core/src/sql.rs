//! A database backed by an upstream SQL server (Postgres), read-only: only the tables its grants name
//! are opened, so nothing else in the upstream is reachable.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::catalog::TableProvider;
use datafusion_federation::FederatedTableProviderAdaptor;

use crate::database::{Database, TableInfo};
use crate::postgres_plan::{PostgresTable, Upstream};
use crate::postgres_transaction::{Connector, Transactions};
use crate::postgres_types::{Tables, arrow_schema, columns};

pub struct SqlDatabase {
    tables: Vec<TableInfo>,
    /// Names this database among those served.
    name: String,
    connector: Arc<Connector>,
    described: Arc<Tables>,
}

impl SqlDatabase {
    /// Connects and opens `tables` (`(schema, table)`); `params` are `Connector`'s.
    pub async fn postgres(params: HashMap<String, String>, tables: Vec<(String, String)>) -> Result<Self, String> {
        static OPENED: AtomicU64 = AtomicU64::new(0);
        let connector = Connector::new(params).await.map_err(|e| e.to_string())?;
        let mut described = Tables::new();
        {
            let connection = connector.pooled().await.map_err(|e| e.to_string())?;
            for (schema, name) in &tables {
                let columns = columns(&connection.conn, schema, name)
                    .await
                    .map_err(|e| format!("{schema}.{name}: {e}"))?
                    .ok_or_else(|| format!("{schema}.{name}: no such table, or it has no columns"))?;
                described.insert((schema.clone(), name.clone()), columns);
            }
        }
        let described = Arc::new(described);
        let mut infos = Vec::new();
        for (schema, name) in tables {
            let arrow_schema = arrow_schema(&described[&(schema.clone(), name.clone())]);
            let mut writer = StreamWriter::try_new(Vec::new(), &arrow_schema).map_err(|e| e.to_string())?;
            let schema_ipc = std::mem::take(writer.get_mut());
            infos.push(TableInfo {
                schema,
                name,
                arrow_schema,
                schema_ipc,
                primary_keys: Vec::new(),
                verbs: vec!["select"],
            });
        }
        Ok(Self {
            tables: infos,
            name: format!("postgres {}", OPENED.fetch_add(1, Ordering::Relaxed)),
            connector: Arc::new(connector),
            described,
        })
    }
}

impl Database for SqlDatabase {
    fn tables(&self) -> Vec<TableInfo> {
        self.tables.clone()
    }

    fn table_provider(
        &self,
        schema: &str,
        table: &str,
        transactions: Option<&Transactions>,
    ) -> Option<Arc<dyn TableProvider>> {
        let info = self.tables.iter().find(|t| t.schema == schema && t.name == table)?;
        let upstream = Arc::new(Upstream {
            connector: Arc::clone(&self.connector),
            transaction: transactions.map(|t| t.of(&self.name, &self.connector)),
            tables: Arc::clone(&self.described),
            database: self.name.clone(),
        });
        let source = PostgresTable { upstream, schema: Arc::clone(&info.arrow_schema) };
        Some(Arc::new(FederatedTableProviderAdaptor::new(Arc::new(source))))
    }

    fn has_function(&self, name: &str, args: &[String]) -> bool {
        crate::functions::has_function(name, args)
    }
}
