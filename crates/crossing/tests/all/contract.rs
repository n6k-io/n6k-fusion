//! The contract, over the wire, of tables held in memory.

use std::sync::Arc;

use n6k_fusion_protocol::provider::Provider;
use n6k_fusion_scan::Scanned;
use n6k_fusion_testing::contract;
use n6k_fusion_testing::memory::{Memory, Row};

struct InMemory(Arc<Memory>);

impl contract::Provider for InMemory {
    const VERBS: &[&str] = &["select", "insert", "update", "delete"];

    async fn make(rows: &[Row]) -> Self {
        Self(Arc::new(Memory::new(rows)))
    }

    fn provider(&self) -> Arc<dyn Provider> {
        Arc::new(Scanned::new(Arc::clone(&self.0) as _))
    }

    async fn stored(&self) -> Vec<Row> {
        self.0.stored()
    }
}

n6k_fusion_testing::provider_contract!(InMemory);
