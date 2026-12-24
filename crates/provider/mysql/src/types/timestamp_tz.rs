use n6k_fusion_common::types::Type;

use super::{Declared, InMySql};

/// MySQL's `TIMESTAMP`, which each session reads in its time zone: UTC, here.
pub(super) struct TimestampTz;

impl InMySql for TimestampTz {
    fn from_mysql(column: &Declared<'_>) -> Option<Type> {
        (column.data_type == "timestamp").then_some(Type::TimestampTz)
    }

    fn cast_as(&self) -> Option<String> {
        Some("DATETIME(6)".to_owned())
    }
}
