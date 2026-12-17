//! The types fusion supports. One that has no `Type` is not served, read or written.

mod cast;
mod columns;
mod common;

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::error::DataFusionError;

pub use cast::Cast;
pub use columns::{Column, Columns};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Type {
    Boolean,
    Int(Int),
    Float(Float),
    Decimal(Decimal),
    Text,
    Binary,
    Date,
    /// In microseconds.
    Time,
    Timestamp(TimeUnit),
    /// In microseconds, and UTC.
    TimestampTz,
    List(Box<Type>),
}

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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Float {
    F32,
    F64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Decimal {
    precision: u8,
    scale: u8,
}

impl Decimal {
    /// Of one whose size is not said: 29 digits before the point, and 9 after.
    pub const DEFAULT: Self = Self { precision: 38, scale: 9 };

    /// The widest whole number.
    pub const WHOLE: Self = Self { precision: 38, scale: 0 };

    /// `None` for a size that Arrow's 128 bits cannot hold.
    pub fn new(precision: u8, scale: u8) -> Option<Self> {
        ((1..=38).contains(&precision) && scale <= precision).then_some(Self { precision, scale })
    }

    pub fn precision(self) -> u8 {
        self.precision
    }

    pub fn scale(self) -> u8 {
        self.scale
    }
}

/// None of these says a value: the client may not see the row it is of.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TypeError {
    #[error("{0} is not a type n6k-fusion supports")]
    Unsupported(String),
    #[error("a {from} cannot be cast to a {to}")]
    NoCast { from: Type, to: Type },
    #[error("a value does not fit exactly in a {0}")]
    DoesNotFit(Type),
    #[error("a {0} and a {1} cannot be compared without a cast")]
    NoCommon(Type, Type),
    #[error("a value is NULL, which it may not be")]
    Null,
    #[error("it is missing")]
    Missing,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("column {column:?}: {error}")]
pub struct ColumnError {
    pub column: String,
    pub error: TypeError,
}

impl From<TypeError> for DataFusionError {
    fn from(error: TypeError) -> Self {
        Self::External(Box::new(error))
    }
}

impl From<ColumnError> for DataFusionError {
    fn from(error: ColumnError) -> Self {
        Self::External(Box::new(error))
    }
}

/// Arrow may hold the values in another way than the type's own: `Cast` makes them that.
impl TryFrom<&Field> for Type {
    type Error = TypeError;

    fn try_from(field: &Field) -> Result<Self, TypeError> {
        match field.extension_type_name() {
            None => of_arrow(field.data_type()),
            Some("arrow.bool8") if *field.data_type() == DataType::Int8 => Ok(Self::Boolean),
            Some(name) => Err(TypeError::Unsupported(name.to_owned())),
        }
    }
}

fn of_arrow(data_type: &DataType) -> Result<Type, TypeError> {
    let unsupported = || TypeError::Unsupported(data_type.to_string());
    Ok(match data_type {
        DataType::Boolean => Type::Boolean,
        DataType::Int8 => Type::Int(Int::I8),
        DataType::Int16 => Type::Int(Int::I16),
        DataType::Int32 => Type::Int(Int::I32),
        DataType::Int64 => Type::Int(Int::I64),
        DataType::UInt8 => Type::Int(Int::U8),
        DataType::UInt16 => Type::Int(Int::U16),
        DataType::UInt32 => Type::Int(Int::U32),
        DataType::UInt64 => Type::Int(Int::U64),
        DataType::Float32 => Type::Float(Float::F32),
        DataType::Float64 => Type::Float(Float::F64),
        DataType::Decimal128(precision, scale) => {
            let scale = u8::try_from(*scale).map_err(|_| unsupported())?;
            Type::Decimal(Decimal::new(*precision, scale).ok_or_else(unsupported)?)
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Type::Text,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => Type::Binary,
        DataType::Date32 => Type::Date,
        DataType::Time32(_) | DataType::Time64(_) => Type::Time,
        DataType::Timestamp(unit, None) => Type::Timestamp(*unit),
        DataType::Timestamp(_, Some(_)) => Type::TimestampTz,
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            Type::List(Box::new(Type::try_from(item.as_ref())?))
        }
        DataType::Dictionary(_, values) => of_arrow(values)?,
        _ => return Err(unsupported()),
    })
}

impl From<&Type> for DataType {
    fn from(of: &Type) -> Self {
        match of {
            Type::Boolean => Self::Boolean,
            Type::Int(Int::I8) => Self::Int8,
            Type::Int(Int::I16) => Self::Int16,
            Type::Int(Int::I32) => Self::Int32,
            Type::Int(Int::I64) => Self::Int64,
            Type::Int(Int::U8) => Self::UInt8,
            Type::Int(Int::U16) => Self::UInt16,
            Type::Int(Int::U32) => Self::UInt32,
            Type::Int(Int::U64) => Self::UInt64,
            Type::Float(Float::F32) => Self::Float32,
            Type::Float(Float::F64) => Self::Float64,
            Type::Decimal(Decimal { precision, scale }) => Self::Decimal128(*precision, *scale as i8),
            Type::Text => Self::Utf8,
            Type::Binary => Self::Binary,
            Type::Date => Self::Date32,
            Type::Time => Self::Time64(TimeUnit::Microsecond),
            Type::Timestamp(unit) => Self::Timestamp(*unit, None),
            Type::TimestampTz => Self::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Type::List(item) => Self::List(Arc::new(Field::new("item", Self::from(item.as_ref()), true))),
        }
    }
}

impl fmt::Display for Type {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Boolean => "BOOLEAN",
            Self::Int(Int::I8) => "TINYINT",
            Self::Int(Int::I16) => "SMALLINT",
            Self::Int(Int::I32) => "INTEGER",
            Self::Int(Int::I64) => "BIGINT",
            Self::Int(Int::U8) => "UTINYINT",
            Self::Int(Int::U16) => "USMALLINT",
            Self::Int(Int::U32) => "UINTEGER",
            Self::Int(Int::U64) => "UBIGINT",
            Self::Float(Float::F32) => "FLOAT",
            Self::Float(Float::F64) => "DOUBLE",
            Self::Decimal(Decimal { precision, scale }) => return write!(f, "DECIMAL({precision},{scale})"),
            Self::Text => "VARCHAR",
            Self::Binary => "BLOB",
            Self::Date => "DATE",
            Self::Time => "TIME",
            Self::Timestamp(TimeUnit::Second) => "TIMESTAMP_S",
            Self::Timestamp(TimeUnit::Millisecond) => "TIMESTAMP_MS",
            Self::Timestamp(TimeUnit::Microsecond) => "TIMESTAMP",
            Self::Timestamp(TimeUnit::Nanosecond) => "TIMESTAMP_NS",
            Self::TimestampTz => "TIMESTAMP WITH TIME ZONE",
            Self::List(item) => return write!(f, "{item}[]"),
        })
    }
}

/// A client may name a type: one nested deeper could overflow the stack, which kills the process.
const DEEPEST_LIST: usize = 64;

impl FromStr for Type {
    type Err = TypeError;

    fn from_str(name: &str) -> Result<Self, TypeError> {
        let unsupported = || TypeError::Unsupported(name.to_owned());
        let upper = name.trim().to_ascii_uppercase();
        let (mut item, mut depth) = (upper.as_str(), 0);
        while let Some(inner) = item.strip_suffix("[]") {
            (item, depth) = (inner.trim_end(), depth + 1);
        }
        if depth > DEEPEST_LIST {
            return Err(unsupported());
        }
        let scalar = match item {
            "BOOLEAN" => Self::Boolean,
            "TINYINT" => Self::Int(Int::I8),
            "SMALLINT" => Self::Int(Int::I16),
            "INTEGER" => Self::Int(Int::I32),
            "BIGINT" => Self::Int(Int::I64),
            "UTINYINT" => Self::Int(Int::U8),
            "USMALLINT" => Self::Int(Int::U16),
            "UINTEGER" => Self::Int(Int::U32),
            "UBIGINT" => Self::Int(Int::U64),
            "FLOAT" => Self::Float(Float::F32),
            "DOUBLE" => Self::Float(Float::F64),
            "DECIMAL" => Self::Decimal(Decimal::DEFAULT),
            // Arrow has no whole number of 128 bits. One of more digits does not fit, and is an error.
            "HUGEINT" => Self::Decimal(Decimal::WHOLE),
            "VARCHAR" => Self::Text,
            "BLOB" => Self::Binary,
            "DATE" => Self::Date,
            "TIME" => Self::Time,
            "TIMESTAMP_S" => Self::Timestamp(TimeUnit::Second),
            "TIMESTAMP_MS" => Self::Timestamp(TimeUnit::Millisecond),
            "TIMESTAMP" => Self::Timestamp(TimeUnit::Microsecond),
            "TIMESTAMP_NS" => Self::Timestamp(TimeUnit::Nanosecond),
            "TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE" => Self::TimestampTz,
            other => Self::Decimal(sized_decimal(other).ok_or_else(unsupported)?),
        };
        Ok((0..depth).fold(scalar, |item, _| Self::List(Box::new(item))))
    }
}

fn sized_decimal(name: &str) -> Option<Decimal> {
    let size = name.strip_prefix("DECIMAL")?.trim_start().strip_prefix('(')?.strip_suffix(')')?;
    let (precision, scale) = size.split_once(',').unwrap_or((size, "0"));
    Decimal::new(precision.trim().parse().ok()?, scale.trim().parse().ok()?)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{Fields, IntervalUnit};

    use super::*;

    fn every() -> Vec<Type> {
        let ints = [Int::I8, Int::I16, Int::I32, Int::I64, Int::U8, Int::U16, Int::U32, Int::U64].map(Type::Int);
        let units = [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond];
        let decimals = [(1, 0), (10, 2), (38, 38)].map(|(p, s)| Type::Decimal(Decimal::new(p, s).unwrap()));
        let others = [
            Type::Boolean,
            Type::Float(Float::F32),
            Type::Float(Float::F64),
            Type::Text,
            Type::Binary,
            Type::Date,
            Type::Time,
            Type::TimestampTz,
        ];
        let scalars: Vec<Type> =
            ints.into_iter().chain(units.map(Type::Timestamp)).chain(decimals).chain(others).collect();
        let list = |of: &Type| Type::List(Box::new(of.clone()));
        let lists: Vec<Type> = scalars.iter().map(list).collect();
        let nested: Vec<Type> = lists.iter().map(list).collect();
        [scalars, lists, nested].concat()
    }

    fn of(data_type: DataType) -> Result<Type, TypeError> {
        Type::try_from(&Field::new("c", data_type, true))
    }

    #[test]
    fn to_arrow_and_back() {
        for each in every() {
            assert_eq!(of(DataType::from(&each)), Ok(each));
        }
    }

    #[test]
    fn to_its_name_and_back() {
        for each in every() {
            assert_eq!(each.to_string().parse(), Ok(each));
        }
    }

    #[test]
    fn other_names() {
        let decimal = |precision, scale| Type::Decimal(Decimal::new(precision, scale).unwrap());
        for (name, expected) in [
            (" bigint ", Type::Int(Int::I64)),
            ("timestamptz", Type::TimestampTz),
            ("DECIMAL", decimal(38, 9)),
            ("HUGEINT", decimal(38, 0)),
            ("DECIMAL(5)", decimal(5, 0)),
            ("decimal (5, 2)[]", Type::List(Box::new(decimal(5, 2)))),
        ] {
            assert_eq!(name.parse(), Ok(expected), "{name}");
        }
    }

    #[test]
    fn names_of_no_type() {
        let deep = format!("BIGINT{}", "[]".repeat(1_000_000));
        for name in [
            "MONEY",
            "",
            "[]",
            "DECIMAL(39,1)",
            "DECIMAL(3,4)",
            "DECIMAL(0,0)",
            "DECIMAL(3,-1)",
            "STRUCT(a INTEGER)",
            &deep,
        ] {
            assert_eq!(name.parse::<Type>(), Err(TypeError::Unsupported(name.to_owned())));
        }
    }

    #[test]
    fn other_layouts_of_the_same_values() {
        let item = || Arc::new(Field::new("element", DataType::LargeUtf8, false));
        let texts = Type::List(Box::new(Type::Text));
        for (layout, expected) in [
            (DataType::LargeUtf8, Type::Text),
            (DataType::Utf8View, Type::Text),
            (DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)), Type::Text),
            (DataType::LargeBinary, Type::Binary),
            (DataType::BinaryView, Type::Binary),
            (DataType::FixedSizeBinary(16), Type::Binary),
            (DataType::Time32(TimeUnit::Second), Type::Time),
            (DataType::Time64(TimeUnit::Nanosecond), Type::Time),
            (DataType::Timestamp(TimeUnit::Nanosecond, Some("America/New_York".into())), Type::TimestampTz),
            (DataType::LargeList(item()), texts.clone()),
            (DataType::FixedSizeList(item(), 2), texts),
        ] {
            assert_eq!(of(layout), Ok(expected));
        }
    }

    #[test]
    fn extensions_are_not_what_they_are_stored_as() {
        let marked = |name: &str, stored: DataType| {
            let metadata = [("ARROW:extension:name".to_owned(), name.to_owned())];
            Field::new("c", stored, true).with_metadata(metadata)
        };
        assert_eq!(Type::try_from(&marked("arrow.bool8", DataType::Int8)), Ok(Type::Boolean));
        let uuid = marked("arrow.uuid", DataType::FixedSizeBinary(16));
        assert_eq!(Type::try_from(&uuid), Err(TypeError::Unsupported("arrow.uuid".to_owned())));
        assert_eq!(of(DataType::List(Arc::new(uuid))), Err(TypeError::Unsupported("arrow.uuid".to_owned())));
    }

    #[test]
    fn arrow_types_that_are_not_supported() {
        for data_type in [
            DataType::Null,
            DataType::Float16,
            DataType::Decimal256(50, 2),
            DataType::Decimal128(10, -2),
            DataType::Duration(TimeUnit::Second),
            DataType::Interval(IntervalUnit::MonthDayNano),
            DataType::Struct(Fields::from(vec![Field::new("a", DataType::Int64, true)])),
        ] {
            assert_eq!(of(data_type.clone()), Err(TypeError::Unsupported(data_type.to_string())));
        }
    }
}
