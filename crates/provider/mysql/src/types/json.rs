use n6k_fusion_common::types::Type;

use super::{Declared, InMySql};

pub(super) struct Json;

impl InMySql for Json {
    fn from_mysql(column: &Declared<'_>) -> Option<Type> {
        (column.data_type == "json").then_some(Type::Json)
    }

    fn held(&self) -> bool {
        true
    }
}
