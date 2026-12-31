use n6k_fusion_common::types::{Float, Type};

use super::InDatabricks;

impl InDatabricks for Float {
    fn from_databricks(named: &str) -> Option<Type> {
        match named {
            "float" => Some(Type::Float(Self::F32)),
            "double" => Some(Type::Float(Self::F64)),
            _ => None,
        }
    }

    fn cast_as(&self) -> Option<String> {
        match self {
            Self::F32 => Some("FLOAT".to_owned()),
            Self::F64 => Some("DOUBLE".to_owned()),
            Self::F16 => None,
        }
    }
}
