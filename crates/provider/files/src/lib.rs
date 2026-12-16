//! A database whose tables are files, only read.

mod read;
mod table;

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionConfig;
use n6k_fusion_core::database::{Commits, Database, TableInfo};
use n6k_fusion_core::error::{ErrorKind, ProviderError};
use n6k_fusion_core::held::scan_of;
use n6k_fusion_core::memory;
use n6k_fusion_core::transaction::Transaction;
use n6k_fusion_core::write::{Output, Plan};

use crate::table::Table;

pub struct FilesDatabase {
    tables: Vec<Table>,
}

impl FilesDatabase {
    /// `tables` are `(schema, name, path)`: a path is a file, a directory, or a directory's files by a glob.
    pub async fn open(tables: Vec<(String, String, String)>) -> Result<Self, String> {
        let state = session().map_err(|e| e.to_string())?;
        let mut opened = Vec::new();
        for (schema, name, path) in tables {
            let table = Table::open(&state, &schema, &name, &path).await;
            opened.push(table.map_err(|e| format!("{schema}.{name}: {e}"))?);
        }
        Ok(Self { tables: opened })
    }
}

/// What the Parquet reader decodes is not counted in the client's memory, so a scan reads one file at a time.
/// Statistics would open every file, a hidden partition's too.
fn session() -> Result<SessionState> {
    let config = SessionConfig::new().with_target_partitions(1).with_collect_statistics(false);
    Ok(SessionStateBuilder::new().with_config(config).with_runtime_env(memory::runtime()?).build())
}

struct Nothing;

#[async_trait]
impl Transaction for Nothing {
    async fn commit(&self) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl Database for FilesDatabase {
    fn tables(&self) -> Vec<TableInfo> {
        self.tables.iter().map(|t| t.info.clone()).collect()
    }

    fn can_run(&self, read: &LogicalPlan) -> bool {
        scan_of(read).is_some()
    }

    fn commits(&self) -> Commits {
        Commits::Alone
    }

    async fn begin(&self, _single_read: bool) -> Result<Arc<dyn Transaction>> {
        Ok(Arc::new(Nothing))
    }

    async fn execute(&self, _: Arc<dyn Transaction>, plan: Plan) -> Result<Output> {
        let plan = match plan {
            Plan::Read(plan) => plan,
            Plan::Write(write) => {
                let refusal = format!("{} does not take writes: it is read from files", write.name());
                return Err(ProviderError::of(ErrorKind::Permission, refusal));
            }
        };
        let (scan, predicate) =
            scan_of(&plan).ok_or_else(|| DataFusionError::NotImplemented(format!("a {} node", plan.display())))?;
        let (schema, name) = (scan.table_name.schema().unwrap_or_default(), scan.table_name.table());
        let table = self.tables.iter().find(|t| t.info.schema == schema && t.info.name == name);
        let table = table.ok_or_else(|| DataFusionError::Plan(format!("no table {schema}.{name}")))?;
        read::read(&session()?, table, scan, predicate).await.map(Output::Rows)
    }

    fn has_function(&self, name: &str, args: &[String]) -> bool {
        n6k_fusion_core::functions::has_function(name, args)
    }
}
