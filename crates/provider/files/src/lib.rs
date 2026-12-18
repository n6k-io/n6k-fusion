//! A database whose tables are files, only read.

mod read;
mod table;
mod xlsx;

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionConfig;
use n6k_fusion_core::database::{Commits, Database, DatabaseError, Problems, TableInfo, Unservable};
use n6k_fusion_core::error::{ErrorKind, ProviderError};
use n6k_fusion_core::memory;
use n6k_fusion_core::store::scan_of;
use n6k_fusion_core::transaction::Transaction;
use n6k_fusion_core::types::Type;
use n6k_fusion_core::write::{Output, Plan};

use crate::table::Table;

#[derive(Clone, Debug, PartialEq)]
pub struct TableSpec {
    pub schema: String,
    pub name: String,
    /// A file, a directory, or a directory's files by a glob.
    pub path: String,
    /// Of an xlsx file; without, its first.
    pub sheet: Option<String>,
    /// Columns served as another type than their files hold.
    pub columns: Vec<(String, Type)>,
}

impl TableSpec {
    pub fn new(schema: impl Into<String>, name: impl Into<String>, path: impl Into<String>) -> Self {
        Self { schema: schema.into(), name: name.into(), path: path.into(), sheet: None, columns: Vec::new() }
    }
}

pub struct FilesDatabase {
    asked: Vec<TableSpec>,
    tables: Vec<Arc<Table>>,
    unservable: Vec<Unservable>,
}

impl FilesDatabase {
    pub async fn open(asked: Vec<TableSpec>) -> Result<Self, String> {
        let (opened, problems) = Self::open_reporting_problems(asked).await?;
        problems.into_iter().next().map_or(Ok(opened), |(name, why)| Err(format!("{name}: {why}")))
    }

    async fn open_reporting_problems(asked: Vec<TableSpec>) -> Result<(Self, Problems), String> {
        let state = session().map_err(|e| e.to_string())?;
        let mut tables = Vec::new();
        let mut problems = Problems::new();
        let mut unservable = Vec::new();
        for spec in &asked {
            match Table::open(&state, spec).await {
                Ok(table) => tables.push(Arc::new(table)),
                Err(why) => {
                    problems.push((format!("{}.{}", spec.schema, spec.name), why.clone()));
                    let (schema, name) = (spec.schema.clone(), spec.name.clone());
                    unservable.push(Unservable { schema, name, is_rpc: false, why, told: "its files cannot be read" });
                }
            }
        }
        Ok((Self { asked, tables, unservable }, problems))
    }

    /// This database with one table more.
    pub async fn with_table(&self, table: TableSpec) -> Result<Self, String> {
        if self.asked.iter().any(|asked| (&asked.schema, &asked.name) == (&table.schema, &table.name)) {
            return Err(DatabaseError::Duplicate { schema: table.schema, name: table.name }.to_string());
        }
        let mut one = Self::open(vec![table]).await?;
        one.asked.splice(..0, self.asked.iter().cloned());
        one.tables.splice(..0, self.tables.iter().cloned());
        one.unservable.clone_from(&self.unservable);
        Ok(one)
    }
}

/// What the Parquet reader decodes is not counted in the client's memory, so a scan reads one file at a time.
/// Statistics would open every file, a hidden partition's too.
fn session() -> Result<SessionState> {
    let config = SessionConfig::new().with_target_partitions(1).with_collect_statistics(false);
    Ok(SessionStateBuilder::new().with_config(config).with_runtime_env(memory::runtime()?).build())
}

struct NoTransaction;

#[async_trait]
impl Transaction for NoTransaction {
    async fn commit(&self) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl Database for FilesDatabase {
    fn tables(&self) -> Vec<TableInfo> {
        self.tables.iter().map(|t| t.info.clone()).collect()
    }

    fn unservable(&self) -> Vec<Unservable> {
        self.unservable.clone()
    }

    fn refuses(&self, _schema: &str, _table: &str, verb: &str) -> Option<String> {
        (verb != "select").then(|| "it is read from files".to_owned())
    }

    fn reading_can_fail(&self, schema: &str, table: &str) -> bool {
        self.tables.iter().any(|t| t.info.schema == schema && t.info.name == table && t.reading_can_fail())
    }

    fn can_run(&self, read: &LogicalPlan) -> bool {
        scan_of(read).is_some()
    }

    fn commits(&self) -> Commits {
        Commits::Alone
    }

    async fn begin(&self, _single_read: bool) -> Result<Arc<dyn Transaction>> {
        Ok(Arc::new(NoTransaction))
    }

    async fn execute(&self, _: Arc<dyn Transaction>, plan: Plan) -> Result<Output> {
        let plan = match plan {
            Plan::Read(plan) => plan,
            Plan::Write(write) => {
                let refusal = format!("{} does not take writes: it is read from files", write.name());
                return Err(ProviderError::of(ErrorKind::Permission, refusal));
            }
        };
        let scanned =
            scan_of(&plan).ok_or_else(|| DataFusionError::NotImplemented(format!("a {} node", plan.display())))?;
        let of = &scanned.scan.table_name;
        let (schema, name) = (of.schema().unwrap_or_default(), of.table());
        let table = self.tables.iter().find(|t| t.info.schema == schema && t.info.name == name);
        let table = table.ok_or_else(|| DataFusionError::Plan(format!("no table {schema}.{name}")))?;
        read::read(&session()?, table, scanned).await.map(Output::Rows)
    }

    async fn reopened(&self) -> Result<Option<(Arc<dyn Database>, Problems)>, String> {
        let (opened, problems) = Self::open_reporting_problems(self.asked.clone()).await?;
        Ok(Some((Arc::new(opened), problems)))
    }

    fn has_function(&self, name: &str, args: &[Type]) -> bool {
        n6k_fusion_executor_datafusion::functions::has_function(name, args)
    }
}
