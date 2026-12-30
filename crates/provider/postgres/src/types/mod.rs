//! What each type is in Postgres. Each has a file of its own, as in `n6k_fusion_common::types`.

mod bignum;
mod binary;
mod bit;
mod boolean;
mod codec;
mod date;
mod date64;
mod decimal;
mod describe;
mod duration;
mod enumeration;
mod float;
mod int;
mod interval;
mod json;
mod list;
mod moments;
mod null;
mod text;
mod time;
mod timestamp;
mod timestamp_tz;
mod timetz;
mod uuid;

use arrow::array::{Array, ArrayRef, AsArray, new_empty_array};
use arrow::datatypes::{DataType, Field, TimeUnit};
use n6k_fusion_common::types::{Decimal, Fields, Float, Int, Labels, Map, Members, Type};
use n6k_fusion_protocol::provider::Error;
use tokio_postgres::types::{Kind, Type as PgType};

pub use codec::{Encoded, decode_rows, encode, encode_plain};
pub use describe::{Column, Described, PRIVILEGES, Tables, describe, served};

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
    const AS_TEXT: Self = Self { of: Type::Text, cast: Some("text"), name: None };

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

    /// That of a type limited to `labels`, in their order, if it is read as this.
    fn from_labels(_labels: &[String]) -> Option<Base>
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

    /// A value of it, in an array of one, as Postgres reads its text; `None` where that is as fusion writes it.
    fn constant(&self, _value: &ArrayRef) -> CodecResult<Option<String>> {
        Ok(None)
    }

    /// The name of its own that a cast to it has, where that is not what it is sent as.
    fn cast_name(&self) -> Option<String> {
        None
    }

    /// Whether Postgres has no name for it, and takes the text of one for the type of what it is beside.
    fn is_nameless(&self) -> bool {
        false
    }
}

impl InPostgres for Fields {}

impl InPostgres for Map {}

impl InPostgres for Members {}

/// One Postgres has none like.
struct Without;

impl InPostgres for Without {}

fn in_postgres(of: &Type) -> &dyn InPostgres {
    match of {
        Type::Null => &null::Null,
        Type::Boolean => &boolean::Boolean,
        Type::Int(int) => int,
        Type::BigNum => &bignum::BigNum,
        Type::Bit => &bit::Bit,
        Type::TimeTz => &timetz::TimeTz,
        Type::Geometry => &Without,
        Type::Float(float) => float,
        Type::Decimal(size) => size,
        Type::Text => &text::Text,
        Type::Binary => &binary::Binary,
        Type::Date => &date::Date,
        Type::Date64 => &date64::Date64,
        Type::Time => &time::Time,
        Type::Timestamp(unit) => unit,
        Type::TimestampTz => &timestamp_tz::TimestampTz,
        Type::Duration(duration) => duration,
        Type::Interval => &interval::Interval,
        Type::Uuid => &uuid::Uuid,
        Type::Json => &json::Json,
        Type::Enum(labels) => labels,
        Type::List(item) => item,
        Type::Map(map) => map,
        Type::Struct(fields) => fields,
        Type::Union(members) => members,
    }
}

const KNOWN: &[Known] = &[
    Known::of::<boolean::Boolean>(),
    Known::of::<Int>(),
    Known::of::<Float>(),
    Known::of::<Decimal>(),
    Known::of::<text::Text>(),
    Known::of::<binary::Binary>(),
    Known::of::<bit::Bit>(),
    Known::of::<date::Date>(),
    Known::of::<time::Time>(),
    Known::of::<timetz::TimeTz>(),
    Known::of::<TimeUnit>(),
    Known::of::<timestamp_tz::TimestampTz>(),
    Known::of::<interval::Interval>(),
    Known::of::<uuid::Uuid>(),
    Known::of::<json::Json>(),
    Known::of::<Labels>(),
    Known::of::<Box<Type>>(),
];

/// How to tell a type before there is a `Type` to ask.
struct Known {
    from_base: fn(&str, i32) -> Option<Base>,
    from_labels: fn(&[String]) -> Option<Base>,
    decode: Decode,
}

impl Known {
    const fn of<P: InPostgres>() -> Self {
        Self { from_base: P::from_base, from_labels: P::from_labels, decode: P::decode }
    }
}

fn of_base(base: &str, modifier: i32) -> Option<Base> {
    KNOWN.iter().find_map(|known| (known.from_base)(base, modifier))
}

fn of_labels(labels: &[String]) -> Option<Base> {
    KNOWN.iter().find_map(|known| (known.from_labels)(labels))
}

fn decode(sent: &PgType, wanted: &DataType, values: &[Option<&[u8]>]) -> CodecResult<ArrayRef> {
    let found = KNOWN.iter().find_map(|known| (known.decode)(sent, wanted, values));
    found.unwrap_or_else(|| Err(format!("n6k-fusion does not read {sent} values")))
}

fn type_of(held: &DataType) -> CodecResult<Type> {
    let field = Field::new("", held.clone(), true);
    Type::try_from(&field).map_err(|e| e.to_string())
}

/// What Postgres calls the type `encode` gives values of `data_type`.
pub fn sent_as(of: &Type) -> CodecResult<String> {
    if let Type::List(item) = of {
        return Ok(format!("{}[]", sent_as(item)?));
    }
    Ok(element(of)?.name().to_owned())
}

fn element(of: &Type) -> CodecResult<PgType> {
    let array = encode(&new_empty_array(&of.storage()), of)?.data_type;
    match array.kind() {
        Kind::Array(element) => Ok(element.clone()),
        _ => Err(format!("{array} is not an array")),
    }
}

/// The Postgres type a value of `of` is sent to a Postgres client as; `None` if Postgres has none like it.
pub fn pg_type(of: &Type) -> Option<PgType> {
    if let Type::List(_) = of {
        return None;
    }
    element(&sendable(of)?).ok()
}

pub fn sendable(of: &Type) -> Option<Type> {
    in_postgres(of).sendable()
}

/// Whether Postgres has the type: it takes `TIMESTAMP_NS` for its own, and rounds.
pub fn has(of: &Type) -> bool {
    sendable(of).as_ref() == Some(of)
}

/// What a cast to `of` names; `None` if Postgres has no name for it.
pub fn cast_name(of: &Type) -> Option<String> {
    if let Type::List(item) = of {
        return Some(format!("{}[]", cast_name(item)?));
    }
    let own = in_postgres(of);
    if own.is_nameless() {
        return None;
    }
    own.cast_name().or_else(|| sent_as(of).ok())
}

/// The text of `value`, of type `of`, in an array of one, and the type it is then of: `of`, or one Postgres has that
/// holds it exactly.
pub fn constant(value: &ArrayRef, of: &Type) -> Result<(String, Type), Error> {
    if !has(of) {
        // A number wider than Postgres's own is one of those where it is small enough.
        let whole = Type::Int(Int::I64);
        let fitted = whole.fit_from(of, value).ok().filter(|_| matches!(of, Type::Int(_))).map(|value| (value, whole));
        let fitted = fitted.or_else(|| sendable(of).and_then(|to| Some((to.fit_from(of, value).ok()?, to))));
        let (value, of) =
            fitted.ok_or_else(|| Error::not_implemented(format!("postgres has no {of} of this value")))?;
        return constant(&value, &of);
    }
    if let Type::List(item) = of {
        return Ok((array(value, item)?, of.clone()));
    }
    let own = in_postgres(of).constant(value).map_err(Error::invalid)?;
    let text = own.or_else(|| of.write_constant(value));
    let text = text.ok_or_else(|| Error::not_implemented(format!("n6k-fusion does not serve {of} constants yet")))?;
    Ok((text, of.clone()))
}

/// The one list of `value` as Postgres writes an array.
fn array(value: &ArrayRef, item: &Type) -> Result<String, Error> {
    if let Type::List(_) = item {
        // Of more than one dimension, whose items are all as long as each other.
        return Err(Error::not_implemented("n6k-fusion does not hand postgres constants of lists of lists"));
    }
    let items = value.as_list::<i32>().value(0);
    let write = |at: usize| match items.is_null(at) {
        true => Ok("NULL".to_owned()),
        false => {
            let (text, _) = constant(&items.slice(at, 1), item)?;
            Ok(format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\"")))
        }
    };
    Ok(format!("{{{}}}", (0..items.len()).map(write).collect::<Result<Vec<_>, Error>>()?.join(",")))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{TimestampNanosecondArray, UInt64Array};

    use super::*;

    #[test]
    fn lists() {
        let said = |name: &str, text: &str| {
            let of: Type = name.parse().unwrap();
            constant(&of.read_constant(text).unwrap(), &of).map(|(text, _)| text)
        };
        let texts = r#"['a, b', NULL, 'NULL', '', 'a"b', 'c\\d', '{x}', 'it\'s']"#;
        assert_eq!(said("VARCHAR[]", texts).unwrap(), r#"{"a, b",NULL,"NULL","","a\"b","c\\d","{x}","it's"}"#);
        assert_eq!(said("BIGINT[]", "[1, NULL]").unwrap(), r#"{"1",NULL}"#);
        assert_eq!(said("BLOB[]", "[a]").unwrap(), r#"{"\\x61"}"#);
        assert_eq!(said("VARCHAR[]", "[]").unwrap(), "{}");
        assert!(said("VARCHAR[][]", "[[a]]").is_err());
    }

    #[test]
    fn sent_exactly_or_not_at_all() {
        let sent = |values: ArrayRef| {
            let of = type_of(values.data_type()).unwrap();
            sendable(&of).unwrap().fit(&values).map(|values| encode_plain(&values).unwrap().data_type)
        };
        assert_eq!(sent(Arc::new(UInt64Array::from(vec![u64::MAX]))), Ok(PgType::NUMERIC_ARRAY));
        assert_eq!(sent(Arc::new(TimestampNanosecondArray::from(vec![1000]))), Ok(PgType::TIMESTAMP_ARRAY));
        assert!(sent(Arc::new(TimestampNanosecondArray::from(vec![1]))).is_err());
    }
}
