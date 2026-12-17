use n6k_fusion_core::types::Type;

use super::InPostgres;

pub(super) struct Null;

impl InPostgres for Null {
    fn sendable(&self) -> Option<Type> {
        Some(Type::Text)
    }
}
