use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::memory::MemTable;
use datafusion::catalog::{Session as DataFusionSession, TableProvider};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;

use crate::stream::MAX_FRAME_ROWS;
use n6k_fusion_core::context;
use n6k_fusion_core::database::{Database, TableInfo};
use n6k_fusion_core::split::{self, Part};
use n6k_fusion_core::transaction::Transactions;
use n6k_fusion_core::types::Columns;
use n6k_fusion_core::view;
use n6k_fusion_core::write::Rows;

/// `(catalog, schema, table)`
pub type Name = (String, String, String);

/// The catalog, then the schema, of the rows a client sends, which are tables named by their seam.
pub const SEAMS: (&str, &str) = ("n6k seams", "main");

/// What one statement reads: the databases open on its socket, its link's own first.
pub struct Session {
    pub context: SessionContext,
    parts: Vec<Arc<Part>>,
    /// The databases open on its socket that are not there any more, and why.
    gone: Vec<(String, String)>,
}

pub fn why_broken(catalog: &str, database: &dyn Database, schema: &str, table: &str) -> Option<String> {
    let broken = database.unservable();
    broken.iter().find(|of| !of.is_rpc && of.is(schema, table)).map(|of| of.message(catalog))
}

impl Session {
    pub fn new(
        databases: Vec<(String, Arc<dyn Database>)>,
        gone: Vec<(String, String)>,
        transactions: Option<&Arc<Transactions>>,
    ) -> Result<Self> {
        let state = n6k_fusion_executor_datafusion::state(MAX_FRAME_ROWS)?;
        let part = |(name, database)| {
            let transactions = transactions.cloned();
            Arc::new(Part { name, database, transactions, scope: context::current().unwrap_or_default() })
        };
        let parts = databases.into_iter().map(part).collect();
        Ok(Self { context: SessionContext::new_with_state(state), parts, gone })
    }

    pub fn databases(&self) -> impl Iterator<Item = &Arc<dyn Database>> {
        self.parts.iter().map(|part| &part.database)
    }

    pub fn why_gone(&self, catalog: &str) -> Option<&str> {
        self.gone.iter().find(|(name, _)| name == catalog).map(|(_, why)| why.as_str())
    }

    /// A table the client may name: without a catalog, one of the link's own database.
    pub fn find(&self, catalog: Option<&str>, schema: &str, table: &str) -> Option<(&Arc<Part>, TableInfo)> {
        let part = match catalog {
            Some(catalog) => self.parts.iter().find(|part| part.name == catalog)?,
            None => self.parts.first()?,
        };
        Some((part, part.database.table(schema, table)?))
    }

    /// Why a table the client may name cannot be served.
    pub fn why_broken(&self, catalog: Option<&str>, schema: &str, table: &str) -> Option<String> {
        let part = match catalog {
            Some(catalog) => self.parts.iter().find(|part| part.name == catalog)?,
            None => self.parts.first()?,
        };
        why_broken(&part.name, &*part.database, schema, table)
    }

    /// The rows of `table` that its grants let a client see; `None` if it may read none.
    pub fn provider(part: &Arc<Part>, table: &TableInfo) -> Result<Option<Arc<dyn TableProvider>>> {
        let grant = part.database.grant(&table.schema, &table.name, "select");
        if !grant.given() {
            return Ok(None);
        }
        let visible = grant.filter().cloned();
        Ok(Some(match part.database.view(&table.schema, &table.name) {
            Some(plan) => view::table(part, table, plan?, visible)?,
            None => split::table(part, table.readable(), visible),
        }))
    }
}

/// Rows the client sends, which a plan may name before they have come.
#[derive(Debug)]
pub struct Seam {
    pub id: i64,
    pub columns: Columns,
    rows: OnceLock<Rows>,
}

impl Seam {
    pub fn new(id: i64, columns: Columns) -> Self {
        Self { id, columns, rows: OnceLock::new() }
    }

    pub fn fill(&self, rows: Rows) {
        let _ = self.rows.set(rows);
    }

    pub fn rows(&self) -> Option<&Rows> {
        self.rows.get()
    }
}

#[async_trait]
impl TableProvider for Seam {
    fn schema(&self) -> SchemaRef {
        Arc::clone(self.columns.arrow())
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        session: &dyn DataFusionSession,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let rows =
            self.rows().ok_or_else(|| DataFusionError::Internal("rows were read before they came".to_owned()))?;
        let rows = MemTable::try_new(Arc::clone(&rows.schema), vec![rows.batches.clone()])?;
        rows.scan(session, projection, filters, limit).await
    }
}
