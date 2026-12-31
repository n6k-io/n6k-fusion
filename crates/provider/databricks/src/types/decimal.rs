use n6k_fusion_common::types::{Decimal, Type};

use super::InDatabricks;

impl InDatabricks for Decimal {
    fn from_databricks(named: &str) -> Option<Type> {
        named.starts_with("decimal(").then(|| named.to_uppercase().parse().ok())?
    }

    fn cast_as(&self) -> Option<String> {
        Some(Type::Decimal(*self).to_string())
    }
}
