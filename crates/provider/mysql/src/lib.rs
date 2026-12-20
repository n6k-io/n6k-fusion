//! The databases of a MySQL server, each served as a schema. Only read, for now.

mod sql;
mod transaction;
mod types;

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use mysql_async::{Opts, OptsBuilder, Pool};
use n6k_fusion_core::database::{Commits, Database, Problems, TableInfo};
use n6k_fusion_core::net::BlockNetworks;
use n6k_fusion_core::split;
use n6k_fusion_core::transaction::Transaction as Part;
use n6k_fusion_core::write::{Output, Plan};
use n6k_fusion_sql::to_sql;

use crate::sql::My;
use crate::transaction::{Transaction, my_error, stream};
use crate::types::{Described, Tables, describe, served};

/// Run on each connection, and again each time the pool resets one.
const SETUP: &str = "SET NAMES utf8mb4, time_zone = '+00:00', \
                     sql_mode = CONCAT(@@sql_mode, ',ANSI_QUOTES,NO_BACKSLASH_ESCAPES')";

pub struct MySqlDatabase {
    pool: Pool,
    /// `(database, table)`; `None` for all the user may see.
    asked: Option<Vec<(String, String)>>,
    tables: Vec<TableInfo>,
    described: Arc<Tables>,
}

impl MySqlDatabase {
    /// Connects to the server at `url`, and opens `tables` (`(database, table)`) or all the user may see.
    /// Outside `block`, at the addresses its host resolves to now: later connections do not resolve it again.
    pub async fn connect(
        url: &str,
        tables: Option<Vec<(String, String)>>,
        block: &BlockNetworks,
    ) -> Result<Self, String> {
        let opts = Opts::from_url(url).map_err(|_| "its URL is not one MySQL takes".to_owned())?;
        let mut builder = OptsBuilder::from_opts(opts.clone()).setup(vec![SETUP]);
        if !block.is_empty() {
            let found = block.resolve(opts.ip_or_hostname(), opts.tcp_port()).await?;
            builder = builder.resolved_ips(Some(found.iter().map(|addr| addr.ip()).collect::<Vec<_>>()));
        }
        let pool = Pool::new(builder);
        let is_all = tables.is_none();
        let (opened, missing) = Self::open(pool, tables).await?;
        if is_all && opened.tables.is_empty() {
            return Err("the user may read no table of it".to_owned());
        }
        missing.into_iter().next().map_or(Ok(opened), |(name, why)| Err(format!("{name}: {why}")))
    }

    async fn open(pool: Pool, asked: Option<Vec<(String, String)>>) -> Result<(Self, Problems), String> {
        let failed = |e| my_error(e).to_string();
        let found = describe(&mut pool.get_conn().await.map_err(failed)?).await.map_err(failed)?;
        let mut described = Tables::new();
        let mut tables = Vec::new();
        for Described { schema, name, columns, primary_key, unique_keys } in found {
            let key = (schema.clone(), name.clone());
            if asked.as_ref().is_some_and(|asked| !asked.contains(&key)) {
                continue;
            }
            tables.push(TableInfo {
                schema,
                name,
                columns: served(&columns),
                primary_keys: primary_key,
                unique_keys,
                row_ids: false,
                verbs: vec!["select"],
            });
            described.insert(key, columns);
        }
        let missing = asked.iter().flatten().filter(|table| !described.contains_key(*table));
        let missing =
            missing.map(|(s, t)| (format!("{s}.{t}"), "no such table, or the user may not see it".to_owned()));
        let missing = missing.collect();
        Ok((Self { pool, asked, tables, described: Arc::new(described) }, missing))
    }
}

#[async_trait]
impl Database for MySqlDatabase {
    fn tables(&self) -> Vec<TableInfo> {
        self.tables.clone()
    }

    fn refuses(&self, _schema: &str, _table: &str, verb: &str) -> Option<String> {
        (verb != "select").then(|| "n6k-fusion only reads MySQL".to_owned())
    }

    fn can_run(&self, read: &LogicalPlan) -> bool {
        split::scan(read).is_some() || to_sql::<My>(read, &self.described).is_ok()
    }

    fn commits(&self) -> Commits {
        Commits::Transactions
    }

    async fn begin(&self, single_read: bool) -> Result<Arc<dyn Part>, DataFusionError> {
        Ok(Arc::new(Transaction::new(&self.pool, single_read)))
    }

    async fn execute(&self, transaction: Arc<dyn Part>, plan: Plan) -> Result<Output, DataFusionError> {
        let transaction = n6k_fusion_core::transaction::of::<Transaction>(transaction)?;
        match plan {
            Plan::Read(plan) => {
                let schema = Arc::new(plan.schema().as_arrow().clone());
                let sql = to_sql::<My>(&plan, &self.described)?;
                let rows = stream(transaction, sql, Arc::clone(&schema));
                Ok(Output::Rows(Box::pin(RecordBatchStreamAdapter::new(schema, rows))))
            }
            Plan::Write(write) => Err(DataFusionError::NotImplemented(format!("writing {} in mysql", write.name()))),
        }
    }

    /// `None` if it is as it was.
    async fn reopened(&self) -> Result<Option<(Arc<dyn Database>, Problems)>, String> {
        let keys = |table: &TableInfo| (table.primary_keys.clone(), table.unique_keys.clone());
        let (now, problems) = Self::open(self.pool.clone(), self.asked.clone()).await?;
        let same = now.described == self.described && now.tables.iter().map(keys).eq(self.tables.iter().map(keys));
        Ok((!same).then(|| (Arc::new(now) as _, problems)))
    }
}
