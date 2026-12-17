use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::DataType;

use super::definition::{Definition, shown};
use super::{Type, TypeError, numbers};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Int {
    I8,
    I16,
    I32,
    I64,
    U8,
    U16,
    U32,
    U64,
}

impl Definition for Int {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        Some(Ok(Type::Int(match held {
            DataType::Int8 => Self::I8,
            DataType::Int16 => Self::I16,
            DataType::Int32 => Self::I32,
            DataType::Int64 => Self::I64,
            DataType::UInt8 => Self::U8,
            DataType::UInt16 => Self::U16,
            DataType::UInt32 => Self::U32,
            DataType::UInt64 => Self::U64,
            _ => return None,
        })))
    }

    fn from_name(name: &str) -> Option<Type> {
        Some(Type::Int(match name.to_ascii_uppercase().as_str() {
            "TINYINT" => Self::I8,
            "SMALLINT" => Self::I16,
            "INTEGER" => Self::I32,
            "BIGINT" => Self::I64,
            "UTINYINT" => Self::U8,
            "USMALLINT" => Self::U16,
            "UINTEGER" => Self::U32,
            "UBIGINT" => Self::U64,
            _ => return None,
        }))
    }

    fn arrow(&self) -> DataType {
        match self {
            Self::I8 => DataType::Int8,
            Self::I16 => DataType::Int16,
            Self::I32 => DataType::Int32,
            Self::I64 => DataType::Int64,
            Self::U8 => DataType::UInt8,
            Self::U16 => DataType::UInt16,
            Self::U32 => DataType::UInt32,
            Self::U64 => DataType::UInt64,
        }
    }

    fn name(&self) -> String {
        let name = match self {
            Self::I8 => "TINYINT",
            Self::I16 => "SMALLINT",
            Self::I32 => "INTEGER",
            Self::I64 => "BIGINT",
            Self::U8 => "UTINYINT",
            Self::U16 => "USMALLINT",
            Self::U32 => "UINTEGER",
            Self::U64 => "UBIGINT",
        };
        name.to_owned()
    }

    fn takes_constant(&self, of: &Type) -> bool {
        numbers::takes_constant(of)
    }

    fn common(&self, other: &Type) -> Option<Type> {
        numbers::common(&Type::Int(*self), other)
    }

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        shown(value)
    }
}
