use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::{DataType, Field};

use super::definition::{Definition, exact, shown, strict};
use super::wide::Wide;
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
    I128,
    U128,
}

impl Int {
    fn wide(self) -> Option<Wide> {
        match self {
            Self::I128 => Some(Wide::I128),
            Self::U128 => Some(Wide::U128),
            _ => None,
        }
    }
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

    /// Without the label, it is any whole `Decimal256`.
    fn from_extension(name: &str, metadata: Option<&str>, held: &DataType) -> Option<Type> {
        [Self::I128, Self::U128]
            .into_iter()
            .find(|int| int.wide().is_some_and(|wide| wide.is(name, metadata, held)))
            .map(Type::Int)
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
            "HUGEINT" => Self::I128,
            "UHUGEINT" => Self::U128,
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
            Self::I128 => Wide::I128.held(),
            Self::U128 => Wide::U128.held(),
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
            Self::I128 => "HUGEINT",
            Self::U128 => "UHUGEINT",
        };
        name.to_owned()
    }

    fn extension(&self) -> Option<&'static str> {
        self.wide().map(Wide::label)
    }

    fn is_comparable(&self) -> bool {
        true
    }

    fn holds_itself(&self) -> bool {
        self.wide().is_some()
    }

    fn takes(&self, from: &Type) -> bool {
        if self.wide().is_some() {
            return numbers::takes_constant(from);
        }
        let labelled = from.is_labelled() && !from.definition().holds_itself();
        !labelled && can_cast_types(&from.storage(), &self.arrow())
    }

    fn takes_constant(&self, of: &Type) -> bool {
        numbers::takes_constant(of)
    }

    fn plain(&self, values: &ArrayRef) -> Option<ArrayRef> {
        match self.wide() {
            Some(wide) => wide.plain(values),
            None => Some(std::sync::Arc::clone(values)),
        }
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        match (self.wide(), from) {
            (Some(wide), _) => wide.fitted(from, values),
            (None, Type::Text) => strict(values, &self.arrow()),
            (None, _) => exact(values, &self.arrow(), values.data_type()),
        }
    }

    fn as_text(&self, values: &ArrayRef) -> Option<ArrayRef> {
        strict(values, &DataType::Utf8)
    }

    fn common(&self, other: &Type) -> Option<Type> {
        numbers::common(&Type::Int(*self), other)
    }

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        shown(value)
    }

    fn duckdb_field(&self, name: &str, nullable: bool) -> Option<Field> {
        self.wide().map(|wide| wide.duckdb_field(name, nullable))
    }

    fn to_duckdb(&self, values: &ArrayRef) -> Option<Result<ArrayRef, TypeError>> {
        self.wide().map(|wide| wide.to_duckdb(values))
    }
}
