use n6k_fusion_common::types::{Int, Type};

use super::InDatabricks;

impl InDatabricks for Int {
    fn from_databricks(named: &str) -> Option<Type> {
        let int = match named {
            "tinyint" => Self::I8,
            "smallint" => Self::I16,
            "int" => Self::I32,
            "bigint" => Self::I64,
            _ => return None,
        };
        Some(Type::Int(int))
    }

    fn cast_as(&self) -> Option<String> {
        let name = match self {
            Self::I8 => "TINYINT",
            Self::I16 => "SMALLINT",
            Self::I32 => "INT",
            Self::I64 => "BIGINT",
            Self::U8 | Self::U16 | Self::U32 | Self::U64 | Self::I128 | Self::U128 => return None,
        };
        Some(name.to_owned())
    }
}
