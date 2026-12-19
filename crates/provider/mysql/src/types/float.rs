use n6k_fusion_core::types::{Float, Type};

use super::{Declared, InMySql};

impl InMySql for Float {
    fn from_mysql(column: &Declared<'_>) -> Option<Type> {
        match column.data_type {
            "float" => Some(Type::Float(Float::F32)),
            "double" => Some(Type::Float(Float::F64)),
            _ => None,
        }
    }

    fn cast_as(&self) -> Option<String> {
        Some("DOUBLE".to_owned())
    }

    fn literal_as_is(&self) -> bool {
        true
    }
}
