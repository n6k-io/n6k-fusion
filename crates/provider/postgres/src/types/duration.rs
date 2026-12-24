use n6k_fusion_common::types::{Duration, Type};

use super::InPostgres;

/// Sent as an interval, of no months or days.
impl InPostgres for Duration {
    fn sendable(&self) -> Option<Type> {
        Some(Type::Interval)
    }
}
