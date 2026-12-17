//! What each type is in Postgres. Each has a file of its own, as in `n6k_fusion_core::types`.

mod binary;
mod boolean;
mod codec;
mod date;
mod decimal;
mod describe;
mod float;
mod int;
mod list;
mod moments;
mod null;
mod text;
mod time;
mod timestamp;
mod timestamp_tz;

use datafusion::arrow::array::{Array, ArrayRef, new_empty_array};
use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result};
use n6k_fusion_core::types::{Decimal, Duration, Fields, Float, Int, Type};
use tokio_postgres::types::{Kind, Type as PgType};

pub use codec::{Encoded, decode_rows, encode};
pub use describe::{Column, Described, Tables, describe, served};

use codec::{CodecResult, Items, not_written};

type Decoded = CodecResult<ArrayRef>;
type Decode = fn(&PgType, &DataType, &[Option<&[u8]>]) -> Option<Decoded>;

/// What a Postgres type is served as.
struct Base {
    of: Type,
    /// The cast that gets it there.
    cast: Option<&'static str>,
    /// What a domain over it is cast to, to be read as it is.
    name: Option<&'static str>,
}

impl Base {
    fn plain(of: Type, name: &'static str) -> Self {
        Self { of, cast: None, name: Some(name) }
    }
}

/// Postgres has none for a type that says nothing here.
trait InPostgres {
    /// That of `base`, a name in `pg_type`, if it is read as this.
    fn from_base(_base: &str, _modifier: i32) -> Option<Base>
    where
        Self: Sized,
    {
        None
    }

    /// `values` as Postgres sends those of type `sent`, if that is read as this. Only of a numeric does `wanted` decide
    /// how it is held.
    fn decode(_sent: &PgType, _wanted: &DataType, _values: &[Option<&[u8]>]) -> Option<Decoded>
    where
        Self: Sized,
    {
        None
    }

    /// The type `encode` takes that is nearest. A timestamp finer than Postgres's may then not fit.
    fn sendable(&self) -> Option<Type> {
        None
    }

    fn encode<'a>(&self, values: &'a dyn Array) -> CodecResult<Items<'a>> {
        not_written(values.data_type())
    }

    /// A value of it, in an array of one, as Postgres reads its text; `None` where DataFusion writes it as well.
    fn constant(&self, _value: &dyn Array) -> CodecResult<Option<String>> {
        Ok(None)
    }
}

impl InPostgres for Duration {}
impl InPostgres for Interval {}
impl InPostgres for Fields {}

struct Interval;

fn in_postgres(of: &Type) -> &dyn InPostgres {
    match of {
        Type::Null => &null::Null,
        Type::Boolean => &boolean::Boolean,
        Type::Int(int) => int,
        Type::Float(float) => float,
        Type::Decimal(size) => size,
        Type::Text => &text::Text,
        Type::Binary => &binary::Binary,
        Type::Date => &date::Date,
        Type::Time => &time::Time,
        Type::Timestamp(unit) => unit,
        Type::TimestampTz => &timestamp_tz::TimestampTz,
        Type::Duration(duration) => duration,
        Type::Interval => &Interval,
        Type::List(item) => item,
        Type::Struct(fields) => fields,
    }
}

const KNOWN: &[Known] = &[
    Known::of::<boolean::Boolean>(),
    Known::of::<Int>(),
    Known::of::<Float>(),
    Known::of::<Decimal>(),
    Known::of::<text::Text>(),
    Known::of::<binary::Binary>(),
    Known::of::<date::Date>(),
    Known::of::<time::Time>(),
    Known::of::<TimeUnit>(),
    Known::of::<timestamp_tz::TimestampTz>(),
    Known::of::<Box<Type>>(),
];

/// How to tell a type before there is a `Type` to ask.
struct Known {
    from_base: fn(&str, i32) -> Option<Base>,
    decode: Decode,
}

impl Known {
    const fn of<P: InPostgres>() -> Self {
        Self { from_base: P::from_base, decode: P::decode }
    }
}

/// Text, for one that is none of those known.
fn of_base(base: &str, modifier: i32) -> Base {
    let found = KNOWN.iter().find_map(|known| (known.from_base)(base, modifier));
    found.unwrap_or(Base { of: Type::Text, cast: Some("text"), name: None })
}

fn decode(sent: &PgType, wanted: &DataType, values: &[Option<&[u8]>]) -> CodecResult<ArrayRef> {
    let found = KNOWN.iter().find_map(|known| (known.decode)(sent, wanted, values));
    found.unwrap_or_else(|| Err(format!("n6k-fusion does not read {sent} values")))
}

fn type_of(held: &DataType) -> Result<Type> {
    Ok(Type::try_from(&Field::new("", held.clone(), true))?)
}

/// What Postgres calls the type `encode` gives values of `data_type`.
pub fn sent_as(data_type: &DataType) -> CodecResult<String> {
    if let DataType::List(item) = data_type {
        return Ok(format!("{}[]", sent_as(item.data_type())?));
    }
    let array = encode(&new_empty_array(data_type))?.data_type;
    match array.kind() {
        Kind::Array(element) => Ok(element.name().to_owned()),
        _ => Err(format!("{array} is not an array")),
    }
}

pub fn sendable(of: &Type) -> Option<Type> {
    in_postgres(of).sendable()
}

/// Whether Postgres has the type, as far as that is known: it takes `TIMESTAMP_NS` for its own, and rounds.
pub fn has(data_type: &DataType) -> bool {
    type_of(data_type).map_or(true, |of| sendable(&of) == Some(of))
}

/// The text Postgres is to cast for `value`; `None` where DataFusion writes it as well.
pub fn constant(value: &ScalarValue) -> Result<Option<String>> {
    let held = value.data_type();
    match type_of(&held).ok().filter(|of| DataType::from(of) == held) {
        Some(of) => in_postgres(&of).constant(value.to_array()?.as_ref()).map_err(DataFusionError::Plan),
        None => Ok(None),
    }
}

/// `value` as a type Postgres has, if one holds it.
pub fn exactly(value: &ScalarValue) -> Result<Option<ScalarValue>> {
    let held = value.to_array()?;
    let nearest = sendable(&type_of(held.data_type())?);
    let fitted = Type::Int(Int::I64).fit(&held).ok().filter(|_| held.data_type().is_integer());
    let fitted = fitted.or_else(|| nearest?.fit(&held).ok());
    fitted.map(|fitted| ScalarValue::try_from_array(&fitted, 0)).transpose()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{TimestampNanosecondArray, UInt64Array};

    use super::*;

    #[test]
    fn sent_exactly_or_not_at_all() {
        let sent = |values: ArrayRef| {
            let of = type_of(values.data_type()).unwrap();
            sendable(&of).unwrap().fit(&values).map(|values| encode(&values).unwrap().data_type)
        };
        assert_eq!(sent(Arc::new(UInt64Array::from(vec![u64::MAX]))), Ok(PgType::NUMERIC_ARRAY));
        assert_eq!(sent(Arc::new(TimestampNanosecondArray::from(vec![1000]))), Ok(PgType::TIMESTAMP_ARRAY));
        assert!(sent(Arc::new(TimestampNanosecondArray::from(vec![1]))).is_err());
    }
}
