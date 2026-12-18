//! What `Date`, `Date64`, `Time`, `Timestamp` and `TimestampTz` are to each other, and to a text.

use datafusion::arrow::array::{ArrayRef, AsArray};
use datafusion::arrow::datatypes::DataType;

use super::Type;
use super::definition::strict;

pub(super) fn common(one: &Type, other: &Type) -> Option<Type> {
    Some(match (one, other) {
        (Type::Date | Type::Date64, Type::Timestamp(unit)) | (Type::Timestamp(unit), Type::Date | Type::Date64) => {
            Type::Timestamp(*unit)
        }
        (Type::Date, Type::Date64) | (Type::Date64, Type::Date) => Type::Date64,
        (Type::Timestamp(one), Type::Timestamp(other)) => Type::Timestamp(*one.max(other)),
        _ => return None,
    })
}

/// Arrow drops what `to` has no room for: `None` unless it `holds` all that each text says.
pub(super) fn from_text(texts: &ArrayRef, to: &DataType, holds: impl Fn(&str) -> bool) -> Option<ArrayRef> {
    let made = strict(texts, to)?;
    let texts = strict(texts, &DataType::Utf8)?;
    texts.as_string::<i32>().iter().flatten().all(|text| holds(text.trim())).then_some(made)
}

/// What comes after the day.
pub(super) fn clock(text: &str) -> &str {
    text.split_once(['T', 't', ' ']).map_or("", |(_, clock)| clock)
}

/// How many digits of a second's fraction count.
pub(super) fn digits(text: &str) -> usize {
    let fraction = text.split_once('.').map_or("", |(_, fraction)| fraction);
    let end = fraction.find(|c: char| !c.is_ascii_digit()).unwrap_or(fraction.len());
    fraction[..end].trim_end_matches('0').len()
}
