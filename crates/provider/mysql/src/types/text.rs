use n6k_fusion_common::types::Type;

use super::{Declared, InMySql};

pub(super) struct Text;

impl InMySql for Text {
    fn from_mysql(column: &Declared<'_>) -> Option<Type> {
        let texts = ["char", "varchar", "tinytext", "text", "mediumtext", "longtext", "enum", "set"];
        texts.contains(&column.data_type).then_some(Type::Text)
    }

    fn cast_as(&self) -> Option<String> {
        Some("CHAR".to_owned())
    }
}
