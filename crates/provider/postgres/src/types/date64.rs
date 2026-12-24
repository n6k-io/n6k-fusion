use n6k_fusion_common::types::Type;

use super::InPostgres;

/// Written as a `date`.
pub(super) struct Date64;

impl InPostgres for Date64 {
    fn sendable(&self) -> Option<Type> {
        Some(Type::Date)
    }
}
