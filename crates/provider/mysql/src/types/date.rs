use n6k_fusion_common::types::Type;

use super::{Declared, InMySql};

pub(super) struct Date;

impl InMySql for Date {
    fn from_mysql(column: &Declared<'_>) -> Option<Type> {
        (column.data_type == "date").then_some(Type::Date)
    }

    fn cast_as(&self) -> Option<String> {
        Some("DATE".to_owned())
    }
}
