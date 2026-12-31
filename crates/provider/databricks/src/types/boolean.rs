use n6k_fusion_common::types::Type;

use super::InDatabricks;

pub(super) struct Boolean;

impl InDatabricks for Boolean {
    fn from_databricks(named: &str) -> Option<Type> {
        (named == "boolean").then_some(Type::Boolean)
    }

    fn cast_as(&self) -> Option<String> {
        Some("BOOLEAN".to_owned())
    }
}
