//! What a host limits the statements of its databases to.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// So many places, which one queue gives out: only it changes them.
#[derive(Debug)]
pub struct Limit {
    most: usize,
    used: AtomicUsize,
}

impl Limit {
    pub fn new(most: NonZeroUsize) -> Arc<Self> {
        Arc::new(Self { most: most.get(), used: AtomicUsize::new(0) })
    }

    pub fn most(&self) -> usize {
        self.most
    }

    pub fn is_full(&self) -> bool {
        self.used.load(Ordering::Relaxed) >= self.most
    }

    pub fn take(&self) {
        self.used.fetch_add(1, Ordering::Relaxed);
    }

    pub fn give_back(&self) {
        self.used.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Of the databases that share it.
#[derive(Debug)]
pub struct DatabaseLimits {
    pub places: Option<Arc<Limit>>,
    /// How long a statement waits for one of `places`.
    pub queue_time: Duration,
    pub query_time: Option<Duration>,
}

/// Each once.
pub fn distinct(all: impl IntoIterator<Item = Arc<DatabaseLimits>>) -> Vec<Arc<DatabaseLimits>> {
    let mut distinct: Vec<Arc<DatabaseLimits>> = Vec::new();
    for limits in all {
        if !distinct.iter().any(|one| Arc::ptr_eq(one, &limits)) {
            distinct.push(limits);
        }
    }
    distinct
}
