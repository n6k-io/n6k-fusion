use n6k_fusion_common::types::Type;

use super::{Declared, InMySql};

pub(super) struct Binary;

impl InMySql for Binary {
    fn from_mysql(column: &Declared<'_>) -> Option<Type> {
        let binaries = ["binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"];
        binaries.contains(&column.data_type).then_some(Type::Binary)
    }

    fn held(&self) -> bool {
        true
    }
}
