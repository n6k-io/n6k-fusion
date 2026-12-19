use datafusion::arrow::datatypes::TimeUnit;
use n6k_fusion_core::types::Type;

use super::{Declared, InMySql};

/// MySQL's `DATETIME`, which has no time zone.
impl InMySql for TimeUnit {
    fn from_mysql(column: &Declared<'_>) -> Option<Type> {
        (column.data_type == "datetime").then_some(Type::Timestamp(TimeUnit::Microsecond))
    }

    fn cast_as(&self) -> Option<String> {
        Some("DATETIME(6)".to_owned())
    }
}
