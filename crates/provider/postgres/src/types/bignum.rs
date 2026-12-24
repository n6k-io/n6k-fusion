use n6k_fusion_common::types::{Decimal, Type};

use super::InPostgres;

/// Written as a `numeric`.
pub(super) struct BigNum;

impl InPostgres for BigNum {
    fn sendable(&self) -> Option<Type> {
        Some(Type::Decimal(Decimal::new(76, 0).expect("a size there is")))
    }
}
