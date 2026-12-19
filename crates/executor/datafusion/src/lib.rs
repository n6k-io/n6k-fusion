//! DataFusion as it runs the plan: what it can run, and where it is made to mean what the client does.

pub mod functions;
mod windows;

use std::sync::Arc;

use datafusion::error::Result;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::optimizer::Optimizer;
use datafusion::prelude::SessionConfig;
use datafusion_federation::{FederationOptimizerRule, FederationOptions};
use n6k_fusion_core::checked::Checked;
use n6k_fusion_core::{fence, memory};

pub use windows::CountWindows;

/// What runs a plan, in batches of `batch_size` rows.
pub fn state(batch_size: usize) -> Result<SessionState> {
    let config = SessionConfig::new()
        .with_batch_size(batch_size)
        .with_round_robin_repartition(false)
        .with_option_extension(FederationOptions::default());
    // Federation hands each subplan whose tables share an upstream to that upstream, as one SQL statement.
    // It runs after DataFusion's own, so upstreams are given plans already optimised.
    let mut rules = Optimizer::new().rules;
    rules.push(Arc::new(FederationOptimizerRule::new()));
    rules.push(Arc::new(Checked));
    Ok(SessionStateBuilder::new()
        .with_config(config)
        .with_optimizer_rules(rules)
        .with_query_planner(Arc::new(fence::Planner))
        .with_default_features()
        .with_runtime_env(memory::runtime()?)
        .with_physical_optimizer_rule(Arc::new(CountWindows))
        .build())
}
