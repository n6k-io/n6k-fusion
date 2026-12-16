use std::collections::HashMap;
use std::sync::Arc;

use datafusion::catalog::memory::{MemTable, MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::catalog::{CatalogProvider, SchemaProvider};
use datafusion::execution::SessionStateBuilder;
use datafusion::optimizer::Optimizer;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_federation::{FederatedQueryPlanner, FederationOptimizerRule, FederationOptions};

use crate::error::LinkError;
use crate::stream::MAX_FRAME_ROWS;
use n6k_fusion_core::checked::Checked;
use n6k_fusion_core::context;
use n6k_fusion_core::database::Database;
use n6k_fusion_core::memory::{self, CountWindows};
use n6k_fusion_core::split::{self, Part};
use n6k_fusion_core::transaction::Transactions;
use n6k_fusion_core::view;
use n6k_fusion_core::write::Rows;

/// Where a session holds the rows a client sends for a statement: the catalog, then the schema, of tables named by
/// their seam. `check_plan` has run before a plan names one, so a client cannot.
pub const SEAMS: (&str, &str) = ("n6k seams", "main");

/// A DataFusion session holding `databases`, each under its name, with the rows their grants let a client see; the
/// first is the default catalog.
pub fn session(
    databases: &[(String, Arc<dyn Database>)],
    transactions: Option<&Arc<Transactions>>,
    seams: &HashMap<i64, Rows>,
) -> Result<SessionContext, LinkError> {
    let default = &databases[0].0;
    let config = SessionConfig::new()
        .with_default_catalog_and_schema(default, "main")
        .with_batch_size(MAX_FRAME_ROWS)
        .with_option_extension(FederationOptions::default());
    // Federation hands each subplan whose tables share an upstream to that upstream, as one SQL statement.
    // It runs after DataFusion's own, so upstreams are given plans already optimised.
    let mut rules = Optimizer::new().rules;
    rules.push(Arc::new(FederationOptimizerRule::new()));
    rules.push(Arc::new(Checked));
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_optimizer_rules(rules)
        .with_query_planner(Arc::new(FederatedQueryPlanner::new()))
        .with_default_features()
        .with_runtime_env(memory::runtime()?)
        .with_physical_optimizer_rule(Arc::new(CountWindows))
        .build();
    let ctx = SessionContext::new_with_state(state);
    for (name, database) in databases {
        let part = Arc::new(Part {
            name: name.clone(),
            database: Arc::clone(database),
            transactions: transactions.cloned(),
            scope: context::current().unwrap_or_default(),
        });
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
            let grant = database.grant(&table.schema, &table.name, "select");
            if grant.given() {
                let visible = grant.filter().cloned();
                let provider = match database.view(&table.schema, &table.name) {
                    Some(plan) => view::table(&part, &table, plan?, visible)?,
                    None => split::table(&part, table.readable(), visible),
                };
                schema.register_table(table.name, provider)?;
            }
        }
    }
    let schema = Arc::new(MemorySchemaProvider::new());
    for (seam, rows) in seams {
        let table = MemTable::try_new(Arc::clone(&rows.schema), vec![rows.batches.clone()])?;
        schema.register_table(seam.to_string(), Arc::new(table))?;
    }
    let catalog = Arc::new(MemoryCatalogProvider::new());
    catalog.register_schema(SEAMS.1, schema)?;
    ctx.register_catalog(SEAMS.0, catalog);
    Ok(ctx)
}
