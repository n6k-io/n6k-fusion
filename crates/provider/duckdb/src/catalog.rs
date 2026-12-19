//! One catalog of a DuckDB database: DuckDB runs what is read of it, and what is written, in a transaction of its own
//! for each client's.

use std::any::Any;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use n6k_fusion_core::database::{Commits, Database, TableInfo};
use n6k_fusion_core::split;
use n6k_fusion_core::transaction::Transaction as Part;
use n6k_fusion_core::types::Type;
use n6k_fusion_core::write::{Output, Plan, ROW_ID};
use n6k_fusion_sql::to_sql;

use crate::DuckDb;
use crate::sql::Duck;
use crate::transaction::{Transaction, stream};
use crate::types::{Described, Tables, describe, served};
use crate::write::Writer;

const VERBS: &[&str] = &["select", "insert", "update", "delete"];

pub struct DuckDbDatabase {
    db: Arc<DuckDb>,
    catalog: String,
    tables: Vec<TableInfo>,
    described: Arc<Tables>,
    read_only: bool,
}

impl DuckDbDatabase {
    /// `catalog` of `db`, or the one it opened with.
    pub async fn open(db: Arc<DuckDb>, catalog: Option<String>) -> Result<Self, String> {
        let found = Arc::clone(&db);
        let opened = tokio::task::spawn_blocking(move || {
            let catalog = match catalog {
                Some(catalog) => catalog,
                None => found.main_catalog()?,
            };
            let known = found.catalogs()?;
            if !known.contains(&catalog) {
                return Err(format!("it has no catalog {catalog:?}, only {}", known.join(", ")));
            }
            let connection = found.connection()?;
            describe(&connection, &catalog).map(|tables| (catalog, tables)).map_err(|e| e.to_string())
        });
        let (catalog, found) = opened.await.map_err(|e| e.to_string())??;
        if found.is_empty() {
            return Err(format!("{catalog} has no tables"));
        }
        let read_only = db.read_only;
        let mut described = Tables::new();
        let mut tables = Vec::new();
        for Described { schema, name, columns, primary_key, unique_keys, is_table } in found {
            let served = served(&columns);
            let row_ids = is_table && !columns.iter().any(|c| c.name.eq_ignore_ascii_case(ROW_ID));
            let verbs = if is_table && !read_only { VERBS } else { &VERBS[..1] };
            described.insert((schema.clone(), name.clone()), columns);
            tables.push(TableInfo {
                schema,
                name,
                columns: served,
                primary_keys: primary_key,
                unique_keys,
                row_ids,
                verbs: verbs.to_vec(),
            });
        }
        Ok(Self { db, catalog, tables, described: Arc::new(described), read_only })
    }
}

#[async_trait]
impl Database for DuckDbDatabase {
    fn tables(&self) -> Vec<TableInfo> {
        self.tables.clone()
    }

    fn refuses(&self, _schema: &str, _table: &str, verb: &str) -> Option<String> {
        (self.read_only && verb != "select").then(|| "it is opened read only".to_owned())
    }

    fn can_run(&self, read: &LogicalPlan) -> bool {
        split::scan(read).is_some() || to_sql::<Duck>(read, &self.described).is_ok()
    }

    fn commits(&self) -> Commits {
        Commits::Transactions
    }

    async fn begin(&self, single_read: bool) -> Result<Arc<dyn Part>, DataFusionError> {
        Ok(Arc::new(Transaction::new(&self.db, &self.catalog, single_read)))
    }

    async fn execute(&self, transaction: Arc<dyn Part>, plan: Plan) -> Result<Output, DataFusionError> {
        let transaction: Arc<dyn Any + Send + Sync> = transaction;
        let transaction = transaction
            .downcast::<Transaction>()
            .map_err(|_| DataFusionError::Internal("another database's transaction".to_owned()))?;
        match plan {
            Plan::Read(plan) => {
                let schema = Arc::new(plan.schema().as_arrow().clone());
                let sql = to_sql::<Duck>(&plan, &self.described)?;
                let rows = stream(transaction, sql, Arc::clone(&schema));
                Ok(Output::Rows(Box::pin(RecordBatchStreamAdapter::new(schema, rows))))
            }
            Plan::Write(mut write) => {
                let source = write.source.take();
                Writer::new(&self.described, &write, source)?.run(&transaction).await
            }
        }
    }

    fn has_function(&self, name: &str, args: &[Type]) -> bool {
        n6k_fusion_executor_datafusion::functions::has_function(name, args)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use datafusion::common::TableReference;
    use datafusion::logical_expr::{LogicalPlanBuilder, LogicalTableSource};
    use futures::{StreamExt, TryStreamExt};

    use super::*;
    use crate::Settings;

    async fn rows(output: Output) -> usize {
        let Output::Rows(rows) = output else { panic!("no rows") };
        let batches: Vec<_> = rows.try_collect().await.unwrap();
        batches.iter().map(|b| b.num_rows()).sum()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_read_left_part_way_lets_another_of_its_transaction_run() {
        let db = DuckDb::open(&Settings::default()).unwrap();
        db.connection().unwrap().execute_batch("CREATE TABLE main.n AS SELECT range AS i FROM range(1000000)").unwrap();
        let served = DuckDbDatabase::open(db, None).await.unwrap();
        let source = Arc::new(LogicalTableSource::new(Arc::clone(served.tables()[0].columns.arrow())));
        let scan = LogicalPlanBuilder::scan(TableReference::partial("main", "n"), source, None).unwrap();
        let scan = scan.build().unwrap();
        let transaction = served.begin(false).await.unwrap();
        let first = served.execute(Arc::clone(&transaction), Plan::Read(scan.clone())).await.unwrap();
        let Output::Rows(mut first) = first else { panic!("no rows") };
        let begun = first.next().await.unwrap().unwrap().num_rows();
        let second = served.execute(Arc::clone(&transaction), Plan::Read(scan)).await.unwrap();
        let second = tokio::time::timeout(Duration::from_secs(10), rows(second)).await;
        assert_eq!(second, Ok(1_000_000));
        let rest: Vec<_> = first.try_collect().await.unwrap();
        assert_eq!(begun + rest.iter().map(|b| b.num_rows()).sum::<usize>(), 1_000_000);
        transaction.commit().await.unwrap();
    }
}
