use std::sync::Arc;

use n6k_fusion_core::database::Database;
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Memory, Row};

struct InMemory(Arc<Memory>);

impl Provider for InMemory {
    async fn make(rows: &[Row]) -> Self {
        Self(Arc::new(Memory::new(rows)))
    }

    fn database(&self) -> Arc<dyn Database> {
        Arc::clone(&self.0) as _
    }

    async fn stored(&self) -> Vec<Row> {
        self.0.stored()
    }
}

n6k_fusion_testing::provider_contract!(InMemory);
