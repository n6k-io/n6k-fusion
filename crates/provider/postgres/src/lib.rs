//! A database backed by an upstream SQL server (Postgres).

mod connector;
mod sql;
mod transaction;
mod types;
mod watch;
mod write;

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::TryStreamExt;

use crate::connector::{Connector, postgres_error};
use crate::sql::to_sql;
use crate::transaction::{Transaction, stream};
use crate::types::{Described, PRIVILEGES, Tables, describe};
pub use crate::watch::{CHANNEL, Changes, TRIGGER, WatchError};
use crate::write::Writer;
use n6k_fusion_core::database::{Commits, Database, Problems, TableInfo, Unservable};
use n6k_fusion_core::outage::Outage;
use n6k_fusion_core::split;
use n6k_fusion_core::transaction::Transaction as Part;
use n6k_fusion_core::types::Type;
use n6k_fusion_core::write::{Output, Plan, ROW_ID};

const VERBS: &[&str] = &["select", "insert", "update", "delete"];

pub struct PostgresDatabase {
    /// `(schema, table)`; `None` for all the user may read.
    asked: Option<Vec<(String, String)>>,
    tables: Vec<TableInfo>,
    connector: Arc<Connector>,
    described: Arc<Tables>,
    /// Those asked for that the user may no longer read.
    unservable: Vec<Unservable>,
    /// The verbs the user has no privilege for, of each table.
    refused: HashMap<(String, String), Vec<&'static str>>,
}

impl PostgresDatabase {
    /// Connects, and opens `tables` (`(schema, table)`) or all the user may read; `params` are `Connector`'s.
    pub async fn connect(
        params: HashMap<String, String>,
        tables: Option<Vec<(String, String)>>,
    ) -> Result<Self, String> {
        let connector = Arc::new(Connector::connect(params).await.map_err(|e| e.to_string())?);
        let is_all = tables.is_none();
        let (opened, missing) = Self::open(connector, tables).await?;
        if is_all && opened.tables.is_empty() {
            return Err("the user may read no table of it".to_owned());
        }
        if let Some(of) = opened.unservable.first() {
            return Err(format!("{}.{}: {}", of.schema, of.name, of.why));
        }
        missing.into_iter().next().map_or(Ok(opened), |(name, why)| Err(format!("{name}: {why}")))
    }

    async fn open(connector: Arc<Connector>, asked: Option<Vec<(String, String)>>) -> Result<(Self, Problems), String> {
        let found = {
            let connection = connector.connect_pooled().await.map_err(|e| e.to_string())?;
            describe(&connection.conn, asked.as_deref()).await.map_err(|e| postgres_error(e).to_string())?
        };
        let mut described = Tables::new();
        let mut tables = Vec::new();
        let (mut unservable, mut refused) = (Vec::new(), HashMap::new());
        for Described { schema, name, columns, primary_key, unique_keys, row_ids, allowed } in found {
            let verbs: Vec<_> =
                PRIVILEGES.into_iter().zip(allowed).filter(|(_, is)| !is).map(|(verb, _)| verb).collect();
            if verbs.contains(&"select") {
                let why = "the user has no SELECT privilege on it".to_owned();
                let told = "it may no longer be read";
                let (schema, name) = (schema.clone(), name.clone());
                unservable.push(Unservable { schema, name, is_rpc: false, why, told });
            }
            refused.insert((schema.clone(), name.clone()), verbs);
            let served = types::served(&columns);
            let row_ids = row_ids && !served.iter().any(|c| c.name.eq_ignore_ascii_case(ROW_ID));
            described.insert((schema.clone(), name.clone()), columns);
            tables.push(TableInfo {
                schema,
                name,
                columns: served,
                primary_keys: primary_key,
                unique_keys,
                row_ids,
                verbs: VERBS.to_vec(),
            });
        }
        let missing = asked.iter().flatten().filter(|table| !described.contains_key(*table));
        let missing = missing.map(|(s, t)| (format!("{s}.{t}"), "no such table, or it has no columns".to_owned()));
        let missing = missing.collect();
        Ok((Self { asked, tables, connector, described: Arc::new(described), unservable, refused }, missing))
    }

    /// It as it is now, as `reopened` gives it; `None` if it is as it was.
    pub async fn refreshed(&self) -> Result<Option<(Self, Problems)>, String> {
        let keys = |table: &TableInfo| (table.primary_keys.clone(), table.unique_keys.clone(), table.row_ids);
        let (now, problems) = Self::open(Arc::clone(&self.connector), self.asked.clone()).await?;
        let same = now.described == self.described
            && now.tables.iter().map(keys).eq(self.tables.iter().map(keys))
            && now.unservable == self.unservable
            && now.refused == self.refused;
        Ok((!same).then_some((now, problems)))
    }

    pub fn outage(&self) -> Arc<Outage> {
        Arc::clone(&self.connector.outage)
    }

    pub async fn changes(&self) -> Result<Changes, WatchError> {
        Changes::of(Arc::clone(&self.connector)).await
    }
}

#[async_trait]
impl Database for PostgresDatabase {
    fn tables(&self) -> Vec<TableInfo> {
        self.tables.clone()
    }

    fn unservable(&self) -> Vec<Unservable> {
        self.unservable.clone()
    }

    fn refuses(&self, schema: &str, table: &str, verb: &str) -> Option<String> {
        let refused = self.refused.get(&(schema.to_owned(), table.to_owned()))?;
        refused.contains(&verb).then(|| format!("the user has no {} privilege on it", verb.to_uppercase()))
    }

    fn reading_can_fail(&self, schema: &str, table: &str) -> bool {
        let columns = self.described.get(&(schema.to_owned(), table.to_owned()));
        columns.is_some_and(|columns| columns.iter().any(|c| c.narrows))
    }

    fn can_run(&self, read: &LogicalPlan) -> bool {
        // Why a scan cannot be written is for `execute` to say.
        split::scan(read).is_some() || to_sql(read, &self.described).is_ok()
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
                let rows = stream(transaction, sql.clone(), Arc::clone(&schema), Arc::clone(&self.described));
                let rows = rows.inspect_err(move |error| {
                    log::info!(target: "n6k_fusion", "a read from Postgres failed: {error}; its SQL: {sql}");
                });
                Ok(Output::Rows(Box::pin(RecordBatchStreamAdapter::new(schema, rows))))
            }
            Plan::Write(mut write) => {
                let source = write.source.take();
                Writer::new(&self.described, &write, source)?.run(&transaction).await
            }
        }
    }

    async fn reopened(&self) -> Result<Option<(Arc<dyn Database>, Problems)>, String> {
        let (opened, problems) = Self::open(Arc::clone(&self.connector), self.asked.clone()).await?;
        Ok(Some((Arc::new(opened), problems)))
    }

    fn has_function(&self, name: &str, args: &[Type]) -> bool {
        n6k_fusion_executor_datafusion::functions::has_function(name, args)
    }
}
