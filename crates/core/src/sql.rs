//! A database backed by an upstream SQL server (Postgres), read-only: only the tables its grants name
//! are opened, so nothing else in the upstream is reachable.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::catalog::TableProvider;
use datafusion::common::TableReference;
use datafusion_table_providers::postgres::PostgresTableFactory;
use datafusion_table_providers::sql::db_connection_pool::postgrespool::PostgresConnectionPool;
use datafusion_table_providers::util::secrets::to_secret_map;

use crate::database::{Database, TableInfo};

struct SqlTable {
    info: TableInfo,
    provider: Arc<dyn TableProvider>,
}

pub struct SqlDatabase {
    tables: Vec<SqlTable>,
}

impl SqlDatabase {
    /// Connects and opens `tables` (`(schema, table)`); `params` are the Postgres pool's
    /// (`host`, `port`, `user`, `pass`, `db`, `sslmode`).
    pub async fn postgres(params: HashMap<String, String>, tables: Vec<(String, String)>) -> Result<Self, String> {
        let pool = PostgresConnectionPool::new(to_secret_map(params))
            .await
            .map_err(|e| format!("cannot connect to postgres: {e}"))?;
        let factory = PostgresTableFactory::new(Arc::new(pool));
        let mut opened = Vec::new();
        for (schema, name) in tables {
            let provider = factory
                .table_provider(TableReference::partial(schema.as_str(), name.as_str()))
                .await
                .map_err(|e| format!("{schema}.{name}: {e}"))?;
            let arrow_schema = provider.schema();
            let mut writer = StreamWriter::try_new(Vec::new(), &arrow_schema).map_err(|e| e.to_string())?;
            let schema_ipc = std::mem::take(writer.get_mut());
            opened.push(SqlTable {
                info: TableInfo {
                    schema,
                    name,
                    arrow_schema,
                    schema_ipc,
                    primary_keys: Vec::new(),
                    verbs: vec!["select"],
                },
                provider,
            });
        }
        Ok(Self { tables: opened })
    }
}

impl Database for SqlDatabase {
    fn tables(&self) -> Vec<TableInfo> {
        self.tables
            .iter()
            .map(|t| TableInfo {
                schema: t.info.schema.clone(),
                name: t.info.name.clone(),
                arrow_schema: Arc::clone(&t.info.arrow_schema),
                schema_ipc: t.info.schema_ipc.clone(),
                primary_keys: t.info.primary_keys.clone(),
                verbs: t.info.verbs.clone(),
            })
            .collect()
    }

    fn table_provider(&self, schema: &str, table: &str) -> Option<Arc<dyn TableProvider>> {
        self.tables
            .iter()
            .find(|t| t.info.schema == schema && t.info.name == table)
            .map(|t| Arc::clone(&t.provider))
    }

    fn has_function(&self, name: &str, args: &[String]) -> bool {
        crate::functions::has_function(name, args)
    }

    fn sends_sql(&self) -> bool {
        true
    }
}
