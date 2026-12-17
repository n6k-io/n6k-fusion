use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::memory::MemTable;
use datafusion::catalog::{Session as DataFusionSession, TableProvider};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::{Expr, TableType};
use datafusion::optimizer::Optimizer;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_federation::{FederationOptimizerRule, FederationOptions};

use crate::stream::MAX_FRAME_ROWS;
use n6k_fusion_core::checked::Checked;
use n6k_fusion_core::context;
use n6k_fusion_core::database::{Database, TableInfo};
use n6k_fusion_core::fence;
use n6k_fusion_core::memory::{self, CountWindows};
use n6k_fusion_core::split::{self, Part};
use n6k_fusion_core::transaction::Transactions;
use n6k_fusion_core::types::Columns;
use n6k_fusion_core::view;
use n6k_fusion_core::write::Rows;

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
        let config =
            SessionConfig::new().with_batch_size(MAX_FRAME_ROWS).with_option_extension(FederationOptions::default());
        // Federation hands each subplan whose tables share an upstream to that upstream, as one SQL statement.
        // It runs after DataFusion's own, so upstreams are given plans already optimised.
        let mut rules = Optimizer::new().rules;
        rules.push(Arc::new(FederationOptimizerRule::new()));
        rules.push(Arc::new(Checked));
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_optimizer_rules(rules)
            .with_query_planner(Arc::new(fence::Planner))
            .with_default_features()
            .with_runtime_env(memory::runtime()?)
            .with_physical_optimizer_rule(Arc::new(CountWindows))
            .build();
        let part = |(name, database)| {
            let transactions = transactions.cloned();
            Arc::new(Part { name, database, transactions, scope: context::current().unwrap_or_default() })
        };
        let parts = databases.into_iter().map(part).collect();
        Ok(Self { context: SessionContext::new_with_state(state), parts, gone })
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
