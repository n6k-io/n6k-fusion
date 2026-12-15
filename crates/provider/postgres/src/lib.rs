//! A database backed by an upstream SQL server (Postgres): only the tables its grants name are opened, so nothing else in the upstream is reachable.

mod connector;
mod plan;
mod sql;
mod transaction;
mod types;
mod write;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::catalog::TableProvider;
use datafusion_federation::FederatedTableProviderAdaptor;

use n6k_fusion_core::database::{Database, DirectWriter, Expr, TableInfo};
use crate::plan::{PostgresTable, Upstream};
use crate::connector::Connector;
use crate::transaction::Transaction;
use crate::types::{Tables, arrow_schema, columns};
use crate::write::PostgresWriter;
use n6k_fusion_core::transaction::Transactions;

const VERBS: &[&str] = &["select", "insert", "update", "delete"];

pub struct SqlDatabase {
    tables: Vec<TableInfo>,
    /// Identifies this database in `Transactions` and to federation; not the name it is served under.
    name: String,
    connector: Arc<Connector>,
    described: Arc<Tables>,
}

impl SqlDatabase {
    /// Connects and opens `tables` (`(schema, table)`); `params` are `Connector`'s.
    pub async fn postgres(params: HashMap<String, String>, tables: Vec<(String, String)>) -> Result<Self, String> {
        static OPENED: AtomicU64 = AtomicU64::new(0);
        let connector = Arc::new(Connector::new(params).await.map_err(|e| e.to_string())?);
        let name = format!("postgres {}", OPENED.fetch_add(1, Ordering::Relaxed));
        let (opened, mut missing) = Self::open(connector, name, tables).await?;
        missing.pop().map_or(Ok(opened), Err)
    }

    /// This database with `tables` as they are now, and what keeps any from being opened. Transactions open
    /// on this one go on in that one.
    pub async fn reopened(&self, tables: Vec<(String, String)>) -> Result<(Self, Vec<String>), String> {
        Self::open(Arc::clone(&self.connector), self.name.clone(), tables).await
    }

    async fn open(
        connector: Arc<Connector>,
        database: String,
        mut tables: Vec<(String, String)>,
    ) -> Result<(Self, Vec<String>), String> {
        let mut described = Tables::new();
        let mut missing = Vec::new();
        {
            let connection = connector.pooled().await.map_err(|e| e.to_string())?;
            for (schema, name) in &tables {
                let columns = columns(&connection.conn, schema, name)
                    .await
                    .map_err(|e| format!("{schema}.{name}: {e}"))?;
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
            infos.push(TableInfo {
                schema,
                name,
                arrow_schema,
                schema_ipc,
                primary_keys: Vec::new(),
                verbs: VERBS.to_vec(),
            });
        }
        Ok((Self { tables: infos, name: database, connector, described }, missing))
    }
}

impl SqlDatabase {
    fn provider(
        &self,
        schema: &str,
        table: &str,
        transactions: Option<&Transactions>,
        visible: Option<Expr>,
    ) -> Option<Arc<dyn TableProvider>> {
        let info = self.tables.iter().find(|t| t.schema == schema && t.name == table)?;
        let upstream = Arc::new(Upstream {
            connector: Arc::clone(&self.connector),
            transaction: transactions.map(|t| Transaction::of(t, &self.name, &self.connector)),
            tables: Arc::clone(&self.described),
            database: self.name.clone(),
        });
        let source = PostgresTable { upstream, schema: Arc::clone(&info.arrow_schema), visible };
        Some(Arc::new(FederatedTableProviderAdaptor::new(Arc::new(source))))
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
        self.provider(schema, table, transactions, None)
    }

    fn transactional(&self) -> bool {
        true
    }

    fn visible_provider(
        &self,
        schema: &str,
        table: &str,
        transactions: Option<&Transactions>,
        visible: &Expr,
    ) -> Option<Arc<dyn TableProvider>> {
        self.provider(schema, table, transactions, Some(visible.clone()))
    }

    fn direct_writer(&self, schema: &str, table: &str, verb: &str) -> Option<Arc<dyn DirectWriter>> {
        self.table(schema, table).filter(|_| VERBS.contains(&verb))?;
        Some(Arc::new(PostgresWriter {
            connector: Arc::clone(&self.connector),
            tables: Arc::clone(&self.described),
            database: self.name.clone(),
            schema: schema.to_owned(),
            table: table.to_owned(),
        }))
    }

    fn has_function(&self, name: &str, args: &[String]) -> bool {
        n6k_fusion_core::functions::has_function(name, args)
    }
}
