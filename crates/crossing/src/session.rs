use std::sync::Arc;

use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::execution::SessionStateBuilder;
use datafusion::optimizer::Optimizer;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_federation::{FederatedQueryPlanner, FederationOptimizerRule, FederationOptions};

use crate::error::LinkError;
use crate::stream::MAX_FRAME_ROWS;
use n6k_fusion_core::database::Database;
use n6k_fusion_core::transaction::Transactions;

/// A DataFusion session holding `databases`, each under its name; the first is the default catalog.
pub fn session(
    databases: &[(String, Arc<dyn Database>)],
    transactions: Option<&Transactions>,
) -> Result<SessionContext, LinkError> {
    let default = &databases[0].0;
    let config = SessionConfig::new()
        .with_default_catalog_and_schema(default, "main")
        .with_batch_size(MAX_FRAME_ROWS)
        .with_option_extension(FederationOptions::default());
    // Federation hands each subplan whose tables share an upstream to that upstream, as one SQL statement.
    // It runs last, after projections fold into scans: federating crossing's raw per-input projections
    // makes DataFusion's unparser alias both sides of a join `derived_projection`.
    let mut rules = Optimizer::new().rules;
    rules.push(Arc::new(FederationOptimizerRule::new()));
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_optimizer_rules(rules)
        .with_query_planner(Arc::new(FederatedQueryPlanner::new()))
        .with_default_features()
        .build();
    let ctx = SessionContext::new_with_state(state);
    for (name, database) in databases {
        let catalog = match ctx.catalog(name) {
            Some(catalog) => catalog,
            None => {
                let catalog = Arc::new(MemoryCatalogProvider::new());
                ctx.register_catalog(name, catalog.clone());
                catalog
            }
        };
        for table in database.tables() {
            let schema = match catalog.schema(&table.schema) {
                Some(schema) => schema,
                None => {
                    let schema = Arc::new(MemorySchemaProvider::new());
                    catalog.register_schema(&table.schema, schema.clone())?;
                    schema
                }
            };
            if let Some(provider) = database.table_provider(&table.schema, &table.name, transactions) {
                schema.register_table(table.name, provider)?;
            }
        }
    }
    Ok(ctx)
}
