use n6k_fusion_common::types::Type;

use super::InDatabricks;

pub(super) struct TimestampTz;

impl InDatabricks for TimestampTz {
    fn from_databricks(named: &str) -> Option<Type> {
        (named == "timestamp").then_some(Type::TimestampTz)
    }

    fn cast_as(&self) -> Option<String> {
        Some("TIMESTAMP".to_owned())
    }
}
