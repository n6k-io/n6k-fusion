use arrow::datatypes::TimeUnit;
use n6k_fusion_common::types::Type;

use super::InDatabricks;

impl InDatabricks for TimeUnit {
    fn from_databricks(named: &str) -> Option<Type> {
        (named == "timestamp_ntz").then_some(Type::Timestamp(TimeUnit::Microsecond))
    }

    fn cast_as(&self) -> Option<String> {
        (*self != TimeUnit::Nanosecond).then(|| "TIMESTAMP_NTZ".to_owned())
    }
}
