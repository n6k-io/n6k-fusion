//! DataFusion counts what it sorts, joins and aggregates in the memory of the client it runs for.

use std::fmt;
use std::sync::Arc;

use datafusion::error::{DataFusionError, Result};
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{MemoryLimit, MemoryPool, MemoryReservation};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use n6k_fusion_common::context;
use n6k_fusion_common::memory::{ClientMemory, Exhausted};

pub fn exhausted(error: Exhausted) -> DataFusionError {
    DataFusionError::ResourcesExhausted(error.to_string())
}

#[derive(Debug)]
struct Pool(Arc<ClientMemory>);

impl fmt::Display for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl MemoryPool for Pool {
    fn name(&self) -> &str {
        "n6k client"
    }

    fn grow(&self, _: &MemoryReservation, additional: usize) {
        self.0.grow(additional);
    }

    fn shrink(&self, _: &MemoryReservation, shrink: usize) {
        self.0.shrink(shrink);
    }

    fn try_grow(&self, _: &MemoryReservation, additional: usize) -> Result<()> {
        self.0.try_grow(additional).map_err(exhausted)
    }

    fn reserved(&self) -> usize {
        self.0.used()
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.0.client_limit())
    }
}

/// For a session that runs a client's plan: it counts here, and fails where it would write to disk.
pub fn runtime() -> Result<Arc<RuntimeEnv>> {
    RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(Pool(context::memory())))
        .with_disk_manager_builder(DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled))
        .build_arc()
}
