//! DataFusion counts what it sorts, joins and aggregates in the memory of the client it runs for.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use datafusion::error::{DataFusionError, Result};
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{MemoryLimit, MemoryPool, MemoryReservation};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use n6k_fusion_common::context;
use n6k_fusion_common::memory::{ClientMemory, Exhausted};

use crate::error::{Error, external};

pub fn exhausted(error: Exhausted) -> DataFusionError {
    external(Error::from(error))
}

/// Why DataFusion was last refused memory. It goes on after some refusals, by the variant of the error, and words others
/// itself.
#[derive(Clone, Debug, Default)]
pub struct Refused(Arc<Mutex<Option<Exhausted>>>);

impl Refused {
    fn note(&self, why: Exhausted) -> DataFusionError {
        let error = DataFusionError::ResourcesExhausted(why.to_string());
        *self.0.lock().expect("refused lock poisoned") = Some(why);
        error
    }

    /// `error`, as ours if it is of a refusal.
    pub fn explain(&self, error: DataFusionError) -> DataFusionError {
        let why = self.0.lock().expect("refused lock poisoned").clone();
        match (error.find_root(), why) {
            (DataFusionError::ResourcesExhausted(_), Some(why)) => exhausted(why),
            _ => error,
        }
    }
}

#[derive(Debug)]
struct Pool {
    client: Arc<ClientMemory>,
    began: Instant,
    used: AtomicUsize,
    peak: AtomicUsize,
    refused: Refused,
}

impl Pool {
    fn new(client: Arc<ClientMemory>, refused: Refused) -> Self {
        Self { client, began: Instant::now(), used: AtomicUsize::new(0), peak: AtomicUsize::new(0), refused }
    }

    fn note(&self, additional: usize) {
        let used = self.used.fetch_add(additional, Ordering::Relaxed) + additional;
        self.peak.fetch_max(used, Ordering::Relaxed);
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        let peak = *self.peak.get_mut();
        if peak > 0 {
            let open = self.began.elapsed();
            log::debug!(target: "n6k_fusion", "DataFusion held up to {peak} bytes for a query, open for {open:?}");
        }
    }
}

impl fmt::Display for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.client.fmt(f)
    }
}

impl MemoryPool for Pool {
    fn name(&self) -> &str {
        "n6k client"
    }

    fn grow(&self, _: &MemoryReservation, additional: usize) {
        self.client.grow(additional);
        self.note(additional);
    }

    fn shrink(&self, _: &MemoryReservation, shrink: usize) {
        self.client.shrink(shrink);
        self.used.fetch_sub(shrink, Ordering::Relaxed);
    }

    fn try_grow(&self, _: &MemoryReservation, additional: usize) -> Result<()> {
        self.client.try_grow(additional).map_err(|why| self.refused.note(why))?;
        self.note(additional);
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.client.used()
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.client.client_limit())
    }
}

/// For a session that runs a client's plan: it counts here, and fails where it would write to disk.
pub fn runtime() -> Result<Arc<RuntimeEnv>> {
    runtime_noting(&Refused::default())
}

pub(crate) fn runtime_noting(refused: &Refused) -> Result<Arc<RuntimeEnv>> {
    RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(Pool::new(context::memory(), refused.clone())))
        .with_disk_manager_builder(DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled))
        .build_arc()
}

#[cfg(test)]
mod tests {
    use datafusion::execution::memory_pool::MemoryConsumer;
    use n6k_fusion_common::memory::ServerMemory;

    use crate::error::{ErrorKind, said};

    use super::*;

    struct Logged(Mutex<Vec<String>>);

    static LOGGED: Logged = Logged(Mutex::new(Vec::new()));

    impl log::Log for Logged {
        fn enabled(&self, _: &log::Metadata) -> bool {
            true
        }

        fn log(&self, record: &log::Record) {
            self.0.lock().unwrap().push(record.args().to_string());
        }

        fn flush(&self) {}
    }

    #[test]
    fn refusal_is_datafusion_s_to_recover_from_and_ours_to_explain() {
        let shared = Arc::new(ServerMemory::new(100, 60));
        let server = ServerMemory::new(usize::MAX, usize::MAX).sharing(shared);
        let (server, refused) = (Arc::new(server), Refused::default());
        let held = |refused: &Refused| {
            let client = Arc::new(ClientMemory::new(Arc::clone(&server)));
            let pool: Arc<dyn MemoryPool> = Arc::new(Pool::new(client, refused.clone()));
            MemoryConsumer::new("a sort").register(&pool)
        };
        let its_own = || DataFusionError::ResourcesExhausted("no disk".to_owned());
        assert_eq!(said(refused.explain(its_own())).message, "no disk");
        let (first, second) = (held(&refused), held(&refused));
        let error = first.try_grow(61).unwrap_err();
        assert!(matches!(error, DataFusionError::ResourcesExhausted(_)), "{error}");
        assert_eq!(said(refused.explain(error)).kind, ErrorKind::Exhausted);
        first.try_grow(60).unwrap();
        let error = second.try_grow(41).unwrap_err();
        assert!(matches!(error, DataFusionError::ResourcesExhausted(_)), "{error}");
        for error in [error, its_own().context("while sorting")] {
            let error = said(refused.explain(error));
            assert_eq!(error.kind, ErrorKind::Limited);
            assert!(error.message.contains("all servers"), "{error}");
        }
        let other = DataFusionError::Execution("no".to_owned());
        assert_eq!(said(refused.explain(other)).kind, ErrorKind::Invalid);
    }

    #[test]
    fn logs_the_most_a_query_held() {
        log::set_logger(&LOGGED).unwrap();
        log::set_max_level(log::LevelFilter::Debug);
        let pool: Arc<dyn MemoryPool> = Arc::new(Pool::new(Arc::new(ClientMemory::unlimited()), Refused::default()));
        let held = MemoryConsumer::new("a sort").register(&pool);
        held.try_grow(1_234_567).unwrap();
        held.shrink(1_000_000);
        held.try_grow(5).unwrap();
        drop((held, pool));
        let logged = LOGGED.0.lock().unwrap();
        assert!(logged.iter().any(|said| said.contains("up to 1234567 bytes")), "{logged:?}");
    }
}
