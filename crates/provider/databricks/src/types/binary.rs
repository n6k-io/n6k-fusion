use n6k_fusion_common::types::Type;

use super::InDatabricks;

pub(super) struct Binary;

impl InDatabricks for Binary {
    fn from_databricks(named: &str) -> Option<Type> {
        (named == "binary").then_some(Type::Binary)
    }

    fn cast_as(&self) -> Option<String> {
        Some("BINARY".to_owned())
    }
}
