//! A remote table's columns: what the remote has them as, and what they are served as.

use std::sync::Arc;

use base64::Engine;
use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use serde_json::{Value as Json, json};

const EXTENSION: &str = "ARROW:extension:name";
const EXTENSION_METADATA: &str = "ARROW:extension:metadata";

pub struct Column {
    pub name: String,
    pub data_type: DataType,
    /// In a plan, exactly as the remote has it: it refuses a read that names another.
    pub remote: Json,
    /// It is read through a cast to `data_type`.
    pub cast: bool,
}

pub fn nullable(kind: &str) -> Json {
    json!({ kind: { "nullability": "NULLABILITY_NULLABLE" } })
}

/// A type Substrait has none for, by DuckDB's name.
fn named(name: &str) -> Json {
    json!({ "userDefined": {
        "nullability": "NULLABILITY_NULLABLE", "typeReference": 0, "typeParameters": [{ "string": name }]
    } })
}

pub fn is_text(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

/// DuckDB's name for a type Substrait has none for.
fn duckdb_name(data_type: &DataType) -> Option<&'static str> {
    Some(match data_type {
        DataType::UInt8 => "UTINYINT",
        DataType::UInt16 => "USMALLINT",
        DataType::UInt32 => "UINTEGER",
        DataType::UInt64 => "UBIGINT",
        DataType::Timestamp(TimeUnit::Second, None) => "TIMESTAMP_S",
        DataType::Timestamp(TimeUnit::Millisecond, None) => "TIMESTAMP_MS",
        DataType::Timestamp(TimeUnit::Nanosecond, None) => "TIMESTAMP_NS",
        _ => return None,
    })
}

/// In a plan; `None` for one no plan can name.
pub fn substrait(data_type: &DataType) -> Option<Json> {
    Some(match data_type {
        DataType::Boolean => nullable("bool"),
        DataType::Int8 => nullable("i8"),
        DataType::Int16 => nullable("i16"),
        DataType::Int32 => nullable("i32"),
        DataType::Int64 => nullable("i64"),
        DataType::Float32 => nullable("fp32"),
        DataType::Float64 => nullable("fp64"),
        text if is_text(text) => nullable("string"),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => nullable("binary"),
        DataType::Date32 => nullable("date"),
        DataType::Time64(TimeUnit::Microsecond) => nullable("time"),
        DataType::Timestamp(TimeUnit::Microsecond, None) => nullable("timestamp"),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => nullable("timestampTz"),
        DataType::Decimal128(precision, scale) => {
            json!({ "decimal": { "nullability": "NULLABILITY_NULLABLE", "precision": precision, "scale": scale } })
        }
        DataType::List(of) | DataType::LargeList(of) => {
            json!({ "list": { "nullability": "NULLABILITY_NULLABLE", "type": substrait(of.data_type())? } })
        }
        other => named(duckdb_name(other)?),
    })
}

/// What a field's type is, DuckDB's own ones undone: it sends a boolean as a byte.
fn plain(field: &Field) -> Option<DataType> {
    let inside = |of: &Arc<Field>| Some(Arc::new(Field::new(of.name(), plain(of)?, of.is_nullable())));
    match field.metadata().get(EXTENSION).map(String::as_str) {
        Some("arrow.bool8") => Some(DataType::Boolean),
        Some(_) => None,
        None => Some(match field.data_type() {
            DataType::List(of) => DataType::List(inside(of)?),
            DataType::LargeList(of) => DataType::LargeList(inside(of)?),
            other => other.clone(),
        }),
    }
}

/// An `ENUM` from how DuckDB writes a type in a field's metadata; `None` for any other.
fn enumeration(metadata: &str) -> Option<String> {
    const BEFORE: &[u8] = &[100, 0, 104, 101, 0, 1, 100, 0, 6, 200, 0];
    let bytes = base64::engine::general_purpose::STANDARD.decode(metadata).ok()?;
    let mut rest = bytes.strip_prefix(BEFORE)?;
    let number = |rest: &mut &[u8]| -> Option<usize> {
        let mut found = 0;
        for shift in (0..35).step_by(7) {
            let (byte, after) = rest.split_first()?;
            *rest = after;
            found |= ((byte & 127) as usize) << shift;
            if byte & 128 == 0 {
                return Some(found);
            }
        }
        None
    };
    let count = number(&mut rest)?;
    rest = rest.strip_prefix(&[201, 0])?;
    if number(&mut rest)? != count {
        return None;
    }
    let mut values = Vec::new();
    for _ in 0..count {
        let length = number(&mut rest)?;
        let (value, after) = rest.split_at_checked(length)?;
        values.push(format!("'{}'", std::str::from_utf8(value).ok()?.replace('\'', "''")));
        rest = after;
    }
    (rest == [255, 255, 255, 255]).then(|| format!("ENUM({})", values.join(", ")))
}

fn servable(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(of) | DataType::LargeList(of) => servable(of.data_type()),
        other => substrait(other).is_some_and(|json| json.get("userDefined").is_none()),
    }
}

impl Column {
    /// `None` for a type that cannot be served.
    pub fn of(field: &Field) -> Option<Self> {
        let through = |remote: Json, data_type: DataType| {
            Some(Self { name: field.name().clone(), data_type, remote, cast: true })
        };
        let metadata = field.metadata().get(EXTENSION_METADATA).map(String::as_str).unwrap_or_default();
        match field.metadata().get(EXTENSION).map(String::as_str) {
            Some("arrow.uuid") => return through(nullable("uuid"), DataType::Utf8),
            // Too large a number is an error there, and not another number.
            Some("arrow.opaque") if metadata.contains("\"hugeint\"") => {
                return through(named("HUGEINT"), DataType::Decimal128(38, 0));
            }
            Some("n6k.duckdb_type") => return through(named(&enumeration(metadata)?), DataType::Utf8),
            _ => {}
        }
        let data_type = plain(field)?;
        // Those a client could not name to this server are served as one it can, that holds every value.
        let wider = match &data_type {
            DataType::UInt8 => Some(DataType::Int16),
            DataType::UInt16 => Some(DataType::Int32),
            DataType::UInt32 => Some(DataType::Int64),
            DataType::UInt64 => Some(DataType::Decimal128(20, 0)),
            DataType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond, None) => {
                Some(DataType::Timestamp(TimeUnit::Microsecond, None))
            }
            DataType::Timestamp(TimeUnit::Nanosecond, None) => Some(DataType::Utf8),
            _ => None,
        };
        if let Some(wider) = wider {
            return through(substrait(&data_type)?, wider);
        }
        if !servable(&data_type) {
            return None;
        }
        Some(Self { name: field.name().clone(), remote: substrait(&data_type)?, data_type, cast: false })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_an_enum() {
        assert_eq!(enumeration("ZABoZQABZAAGyAACyQACAWEBYv////8=").as_deref(), Some("ENUM('a', 'b')"));
        assert_eq!(enumeration("ZABoZQABZAAGyAACyQACAWEBYg=="), None);
        assert_eq!(enumeration(""), None);
    }
}
