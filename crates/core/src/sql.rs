//! A database backed by an upstream SQL server (Postgres), read-only: only the tables its grants name
//! are opened, so nothing else in the upstream is reachable.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::catalog::TableProvider;
use datafusion_federation::FederatedTableProviderAdaptor;
use datafusion_table_providers::sql::db_connection_pool::postgrespool::PostgresConnectionPool;
use datafusion_table_providers::util::secrets::to_secret_map;

use crate::database::{Database, TableInfo};
use crate::postgres_plan::{PostgresTable, Upstream};
use crate::postgres_transaction::{Pools, Transactions, connect};
use crate::postgres_types::{Tables, arrow_schema, columns};

pub struct SqlDatabase {
    tables: Vec<TableInfo>,
    /// Names this database among those served.
    name: String,
    pools: Arc<Pools>,
    described: Arc<Tables>,
}

/// How to reach a Postgres database.
pub struct PostgresOptions {
    /// The pool's `host`, `port`, `user`, `pass`, `db`, `sslmode`.
    pub params: HashMap<String, String>,
    /// Connections for reads outside transactions, and as many again for transactions.
    pub pool_size: u32,
    /// Seconds after which a transaction that runs nothing is ended; 0 for never.
    pub idle_transaction_timeout: u32,
}

impl SqlDatabase {
    /// Connects and opens `tables` (`(schema, table)`).
    pub async fn postgres(options: PostgresOptions, tables: Vec<(String, String)>) -> Result<Self, String> {
        static OPENED: AtomicU64 = AtomicU64::new(0);
        let mut params = options.params;
        params.insert("connection_pool_size".to_owned(), options.pool_size.to_string());
        let pool = async || {
            PostgresConnectionPool::new(to_secret_map(params.clone()))
                .await
                .map(Arc::new)
                .map_err(|e| format!("cannot connect to postgres: {e}"))
        };
        let pools =
            Pools { reads: pool().await?, transactions: pool().await?, idle_timeout: options.idle_transaction_timeout };
        let mut described = Tables::new();
        {
            let connection = connect(&pools.reads).await.map_err(|e| e.to_string())?;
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
            pools: Arc::new(pools),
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
            pools: Arc::clone(&self.pools),
            transaction: transactions.map(|t| t.of(&self.name, &self.pools)),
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
