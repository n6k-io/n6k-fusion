use n6k_fusion_core::types::{Int, Type};

use super::{Declared, InMySql};

impl InMySql for Int {
    fn from_mysql(column: &Declared<'_>) -> Option<Type> {
        let unsigned = column.column_type.contains("unsigned");
        let int = match (column.data_type, unsigned) {
            ("tinyint", false) => Int::I8,
            ("tinyint", true) => Int::U8,
            ("smallint" | "year", false) => Int::I16,
            ("smallint" | "year", true) => Int::U16,
            ("mediumint" | "int", false) => Int::I32,
            ("mediumint" | "int", true) => Int::U32,
            ("bigint", false) => Int::I64,
            ("bigint", true) => Int::U64,
            _ => return None,
        };
        Some(Type::Int(int))
    }

    fn cast_as(&self) -> Option<String> {
        match self {
            Int::I8 | Int::I16 | Int::I32 | Int::I64 => Some("SIGNED".to_owned()),
            Int::U8 | Int::U16 | Int::U32 | Int::U64 => Some("UNSIGNED".to_owned()),
            Int::I128 | Int::U128 => None,
        }
    }

    fn literal_as_is(&self) -> bool {
        true
    }
}
