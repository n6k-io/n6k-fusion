//! The types fusion supports. One that has no `Type` is not served, read or written.
//!
//! Each has a file of its own. To add one, write that, and name it three times here: in `Type`, `Type::definition` and
//! `KNOWN`. What each provider then does with it does not compile until it is said.

mod bignum;
mod binary;
mod bit;
mod boolean;
mod cast;
mod columns;
mod common;
mod constant;
mod date;
mod date64;
mod decimal;
mod definition;
mod duckdb;
mod duration;
mod enumeration;
mod float;
mod geometry;
mod int;
mod interval;
mod json;
mod list;
mod map;
mod moments;
mod null;
mod numbers;
mod structure;
mod text;
mod time;
mod timestamp;
mod timestamp_tz;
mod timetz;
mod union;
mod uuid;
mod wide;

use std::fmt;
use std::str::FromStr;

use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::Expr;

pub use cast::{Cast, cast_call};
pub use columns::{Column, Columns, UNSUPPORTED, UNSUPPORTED_NAME};
pub use decimal::Decimal;
pub use duration::Duration;
pub use enumeration::Labels;
pub use float::Float;
pub use int::Int;
pub use map::Map;
pub use union::Members;

use definition::Definition;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Type {
    /// Of no value but NULL, which is of every other type too.
    Null,
    Boolean,
    Int(Int),
    /// A whole number of any size: of no more than 76 digits here.
    BigNum,
    Float(Float),
    Decimal(Decimal),
    Text,
    Binary,
    Bit,
    Date,
    /// A day, in milliseconds.
    Date64,
    /// In microseconds.
    Time,
    /// In microseconds, with its offset from UTC.
    TimeTz,
    Timestamp(TimeUnit),
    /// In microseconds, and UTC.
    TimestampTz,
    Duration(Duration),
    /// Months, days and nanoseconds, each apart.
    Interval,
    Uuid,
    Json,
    Enum(Labels),
    Geometry,
    List(Box<Type>),
    Map(Map),
    /// Its fields, of which there is at least one, and none of the name of another.
    Struct(Fields),
    Union(Members),
}

pub type Fields = Vec<(String, Type)>;

/// A client may name a type: one nested deeper could overflow the stack, which kills the process.
const DEEPEST: usize = 64;

impl Type {
    /// Whether its fields carry a label its Arrow type alone does not tell (`Definition::extension`).
    pub fn is_labelled(&self) -> bool {
        self.definition().extension().is_some()
    }

    /// The Arrow type that holds it. That alone may not tell it: a field of it does (`field`).
    pub fn storage(&self) -> DataType {
        self.definition().arrow()
    }

    /// A field of it, with the label it needs where its Arrow type alone does not tell it.
    pub fn field(&self, name: &str, nullable: bool) -> Field {
        let field = Field::new(name, self.storage(), nullable);
        let Some(extension) = self.definition().extension() else {
            return field;
        };
        let mut label = std::collections::HashMap::from([("ARROW:extension:name".to_owned(), extension.to_owned())]);
        if let Some(metadata) = self.definition().extension_metadata() {
            label.insert("ARROW:extension:metadata".to_owned(), metadata);
        }
        field.with_metadata(label)
    }

    /// A constant of this, labelled as its fields are.
    pub fn literal(&self, value: datafusion::common::ScalarValue) -> Expr {
        let labelled = self.field("", true);
        let metadata = (!labelled.metadata().is_empty())
            .then(|| datafusion::common::metadata::FieldMetadata::from(labelled.metadata()));
        Expr::Literal(value, metadata)
    }

    /// An expression that casts `expr`, of type `from`, to this by `Cast`.
    pub fn cast_exactly(&self, from: &Self, expr: Expr) -> Expr {
        cast::call(from, self, expr)
    }

    /// Whether Arrow's cast from `from` is the same as `Cast`'s: it takes a labelled type's values for any others they
    /// hold.
    pub fn arrow_casts(&self, from: &Self) -> bool {
        self == from || !self.is_labelled() && (!from.is_labelled() || from.definition().holds_itself())
    }

    /// An expression that casts `expr`, of type `from`, to this.
    pub fn cast(&self, from: &Self, expr: Expr) -> Expr {
        if !self.arrow_casts(from) {
            return self.cast_exactly(from, expr);
        }
        let field = self.field("", true);
        let field = if field.metadata().is_empty() { field } else { field.with_name(self.to_string()) };
        Expr::Cast(datafusion::logical_expr::Cast::new_from_field(Box::new(expr), std::sync::Arc::new(field)))
    }

    fn definition(&self) -> &dyn Definition {
        match self {
            Self::Null => &null::Null,
            Self::Boolean => &boolean::Boolean,
            Self::Int(int) => int,
            Self::BigNum => &bignum::BigNum,
            Self::Float(float) => float,
            Self::Decimal(size) => size,
            Self::Text => &text::Text,
            Self::Binary => &binary::Binary,
            Self::Bit => &bit::Bit,
            Self::Date => &date::Date,
            Self::Date64 => &date64::Date64,
            Self::Time => &time::Time,
            Self::TimeTz => &timetz::TimeTz,
            Self::Timestamp(unit) => unit,
            Self::TimestampTz => &timestamp_tz::TimestampTz,
            Self::Duration(duration) => duration,
            Self::Interval => &interval::Interval,
            Self::Uuid => &uuid::Uuid,
            Self::Json => &json::Json,
            Self::Enum(labels) => labels,
            Self::Geometry => &geometry::Geometry,
            Self::List(item) => item,
            Self::Map(map) => map,
            Self::Struct(fields) => fields,
            Self::Union(members) => members,
        }
    }
}

const KNOWN: &[Known] = &[
    Known::of::<null::Null>(),
    Known::of::<boolean::Boolean>(),
    Known::of::<Int>(),
    Known::of::<bignum::BigNum>(),
    Known::of::<Float>(),
    Known::of::<Decimal>(),
    Known::of::<text::Text>(),
    Known::of::<binary::Binary>(),
    Known::of::<bit::Bit>(),
    Known::of::<date::Date>(),
    Known::of::<date64::Date64>(),
    Known::of::<time::Time>(),
    Known::of::<timetz::TimeTz>(),
    Known::of::<TimeUnit>(),
    Known::of::<timestamp_tz::TimestampTz>(),
    Known::of::<Duration>(),
    Known::of::<interval::Interval>(),
    Known::of::<uuid::Uuid>(),
    Known::of::<json::Json>(),
    Known::of::<Labels>(),
    Known::of::<geometry::Geometry>(),
    Known::of::<Box<Type>>(),
    Known::of::<Map>(),
    Known::of::<Fields>(),
    Known::of::<Members>(),
];

/// How to tell a type before there is a `Type` to ask.
struct Known {
    from_arrow: fn(&DataType) -> Option<Result<Type, TypeError>>,
    from_extension: fn(&str, Option<&str>, &DataType) -> Option<Type>,
    from_name: fn(&str) -> Option<Type>,
}

impl Known {
    const fn of<D: Definition>() -> Self {
        Self { from_arrow: D::from_arrow, from_extension: D::from_extension, from_name: D::from_name }
    }
}

/// None of these but `NoConversion` says a value: the client may not see the row it is of. `NoConversion` says a
/// constant of the client's own.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TypeError {
    #[error("{0} is not a type n6k-fusion supports")]
    Unsupported(String),
    #[error("a {from} cannot be cast to a {to}")]
    NoCast { from: Type, to: Type },
    #[error("a value does not fit exactly in a {0}")]
    DoesNotFit(Type),
    #[error("could not convert {value} to {to}")]
    NoConversion { value: String, to: Type },
    #[error("a {0} and a {1} cannot be compared without a cast")]
    NoCommon(Type, Type),
    #[error("{0} values cannot be compared, sorted or grouped")]
    NotComparable(Type),
    #[error("n6k-fusion does not serve {0} constants yet")]
    NoConstant(Type),
    #[error("{0} is not a type n6k-fusion supports yet: cast the column to another type to read it")]
    AtSource(String),
    #[error("a value is NULL, which it may not be")]
    Null,
    #[error("it is missing")]
    Missing,
}

/// The most of a constant's text an error says.
const MOST_SAID: usize = 64;

impl TypeError {
    pub fn no_conversion(text: &str, to: Type) -> Self {
        let mut said: String = text.chars().take(MOST_SAID).collect();
        if said.len() < text.len() {
            said.push('…');
        }
        Self::NoConversion { value: format!("'{}'", said.replace('\'', "''")), to }
    }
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
        let Some(name) = field.extension_type_name() else {
            return from_arrow(field.data_type());
        };
        let metadata = field.extension_type_metadata();
        let found = KNOWN.iter().find_map(|known| (known.from_extension)(name, metadata, field.data_type()));
        found.ok_or_else(|| TypeError::Unsupported(name.to_owned()))
    }
}

fn from_arrow(held: &DataType) -> Result<Type, TypeError> {
    match held {
        DataType::Dictionary(_, values) => return from_arrow(values),
        DataType::RunEndEncoded(_, values) => return Type::try_from(values.as_ref()),
        _ => {}
    }
    let found = KNOWN.iter().find_map(|known| (known.from_arrow)(held));
    found.unwrap_or_else(|| Err(TypeError::Unsupported(held.to_string())))
}

impl fmt::Display for Type {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.definition().name())
    }
}

impl FromStr for Type {
    type Err = TypeError;

    fn from_str(name: &str) -> Result<Self, TypeError> {
        let found = KNOWN.iter().find_map(|known| (known.from_name)(name.trim()));
        let found = found.filter(|of| of.definition().depth() <= DEEPEST);
        found.ok_or_else(|| TypeError::Unsupported(name.to_owned()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn every() -> Vec<Type> {
        let ints = [Int::I8, Int::I16, Int::I32, Int::I64, Int::U8, Int::U16, Int::U32, Int::U64, Int::I128, Int::U128]
            .map(Type::Int);
        let units = [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond];
        let decimals =
            [(1, 0), (10, 2), (38, 38), (39, 0), (76, 2)].map(|(p, s)| Type::Decimal(Decimal::new(p, s).unwrap()));
        let others = [
            Type::Null,
            Type::Boolean,
            Type::BigNum,
            Type::Float(Float::F16),
            Type::Float(Float::F32),
            Type::Float(Float::F64),
            Type::Text,
            Type::Binary,
            Type::Bit,
            Type::Date,
            Type::Date64,
            Type::Time,
            Type::TimeTz,
            Type::TimestampTz,
            Type::Interval,
            Type::Uuid,
            Type::Geometry,
        ];
        let scalars: Vec<Type> = ints
            .into_iter()
            .chain(units.map(Type::Timestamp))
            .chain(units.map(Duration).map(Type::Duration))
            .chain(decimals)
            .chain(others)
            .collect();
        let list = |of: &Type| Type::List(Box::new(of.clone()));
        let lists: Vec<Type> = scalars.iter().map(list).collect();
        let nested: Vec<Type> = lists.iter().map(list).collect();
        let names = ["a", "With Space", "q\"uote", "select", "é,)(", "x[]"];
        let fields = scalars.iter().chain(&lists).enumerate();
        let whole = Type::Struct(fields.map(|(i, of)| (format!("{}{i}", names[i % 6]), of.clone())).collect());
        let structs = vec![whole.clone(), list(&whole), Type::Struct(vec![("inner".to_owned(), list(&whole))])];
        let maps = vec![
            Type::Map(Map::new(Type::Text, Type::Int(Int::I128))),
            Type::Map(Map::new(Type::Int(Int::I32), list(&Type::TimeTz))),
            list(&Type::Map(Map::new(Type::Text, whole.clone()))),
        ];
        let members = |of: Vec<(&str, Type)>| {
            Type::Union(Members::new(of.into_iter().map(|(n, t)| (n.to_owned(), t)).collect()).unwrap())
        };
        let unions = vec![
            members(vec![("i", Type::Int(Int::I32)), ("s q", Type::Text)]),
            members(vec![("h", Type::Int(Int::I128)), ("l", list(&Type::Bit))]),
        ];
        [scalars, lists, nested, structs, maps, unions].concat()
    }

    fn of(data_type: DataType) -> Result<Type, TypeError> {
        Type::try_from(&Field::new("c", data_type, true))
    }

    #[test]
    fn to_arrow_and_back() {
        for each in every() {
            assert_eq!(Type::try_from(&each.field("c", true)), Ok(each));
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
            ("HUGEINT", Type::Int(Int::I128)),
            ("varint", Type::BigNum),
            ("TIMETZ", Type::TimeTz),
            ("MAP(VARCHAR, INTEGER[])", Type::Map(Map::new(Type::Text, Type::List(Box::new(Type::Int(Int::I32)))))),
            (
                "UNION(a INTEGER, \"b c\" VARCHAR)",
                Type::Union(
                    Members::new(vec![("a".to_owned(), Type::Int(Int::I32)), ("b c".to_owned(), Type::Text)]).unwrap(),
                ),
            ),
            ("null", Type::Null),
            ("DECIMAL(5)", decimal(5, 0)),
            ("decimal (5, 2)[]", Type::List(Box::new(decimal(5, 2)))),
            (
                "struct( Xy  decimal(5,2) [] ,\"b\"\"c\" TIMESTAMP WITH TIME ZONE)",
                Type::Struct(vec![
                    ("Xy".to_owned(), Type::List(Box::new(decimal(5, 2)))),
                    ("b\"c".to_owned(), Type::TimestampTz),
                ]),
            ),
        ] {
            assert_eq!(name.parse(), Ok(expected), "{name}");
        }
    }

    #[test]
    fn names_of_no_type() {
        let deep = format!("BIGINT{}", "[]".repeat(1_000_000));
        let deep_struct = format!("{}BIGINT{}", "STRUCT(a ".repeat(100_000), ")".repeat(100_000));
        let deep_in_both = format!("{}BIGINT{}", "STRUCT(a ".repeat(33), "[])".repeat(33));
        for name in [
            "MONEY",
            "",
            "[]",
            "DECIMAL(77,1)",
            "MAP(VARCHAR)",
            "MAP(VARCHAR, MONEY)",
            "UNION()",
            "UNION(a INTEGER, a VARCHAR)",
            "DECIMAL(3,4)",
            "DECIMAL(0,0)",
            "DECIMAL(3,-1)",
            "STRUCT",
            "STRUCT()",
            "STRUCT(a)",
            "STRUCT(a MONEY)",
            "STRUCT(a INTEGER",
            "STRUCT(a INTEGER))",
            "STRUCT(a INTEGER,)",
            "STRUCT(a INTEGER) (b INTEGER)",
            "STRUCT(\"a INTEGER)",
            "STRUCT(a INTEGER, a BIGINT)",
            "BIGINT[3]",
            &"STRUCT(a ".repeat(100_000),
            &deep,
            &deep_struct,
            &deep_in_both,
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
            (DataType::FixedSizeList(item(), 2), texts.clone()),
            (DataType::ListView(item()), texts.clone()),
            (DataType::LargeListView(item()), texts),
            (DataType::Decimal32(9, 2), Type::Decimal(Decimal::new(9, 2).unwrap())),
            (DataType::Decimal64(18, 2), Type::Decimal(Decimal::new(18, 2).unwrap())),
            (DataType::Decimal256(10, 2), Type::Decimal(Decimal::new(10, 2).unwrap())),
            (
                DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int32, false)),
                    Arc::new(Field::new("values", DataType::Utf8, true)),
                ),
                Type::Text,
            ),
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
        let other = marked("arrow.opaque", DataType::FixedSizeBinary(16));
        assert_eq!(Type::try_from(&other), Err(TypeError::Unsupported("arrow.opaque".to_owned())));
        assert_eq!(of(DataType::List(Arc::new(other))), Err(TypeError::Unsupported("arrow.opaque".to_owned())));
    }

    #[test]
    fn arrow_types_that_are_not_supported() {
        let field = |name: &str, of: DataType| Field::new(name, of, true);
        for data_type in [
            DataType::Decimal128(10, -2),
            DataType::Struct(Default::default()),
            DataType::Struct(vec![field("a", DataType::Int64), field("a", DataType::Utf8)].into()),
        ] {
            assert_eq!(of(data_type.clone()), Err(TypeError::Unsupported(data_type.to_string())));
        }
        let inside = DataType::Decimal128(10, -2);
        let error = of(DataType::Struct(vec![field("a", inside.clone())].into())).unwrap_err();
        assert_eq!(error, TypeError::Unsupported(inside.to_string()));
    }
}
