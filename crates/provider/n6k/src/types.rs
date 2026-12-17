//! A remote table's columns: what the remote has them as, and what they are served as.

use base64::Engine;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use n6k_fusion_core::types::{Decimal, Type, TypeError, UNSUPPORTED};
use n6k_fusion_crossing::types::{named, said};
use serde_json::{Value as Json, json};

pub struct Column {
    pub name: String,
    pub data_type: Type,
    /// In a plan, exactly as the remote has it: it refuses a read that names another.
    pub remote: Json,
    /// It is read through a cast to `data_type`.
    pub cast: bool,
    /// What its own type is called, if that is not supported: it is then read as text.
    pub unsupported: Option<String>,
}

pub fn nullable(kind: &str) -> Json {
    json!({ kind: { "nullability": "NULLABILITY_NULLABLE" } })
}

pub fn is_text(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

/// In a plan.
pub fn substrait(data_type: &DataType) -> Result<Json, TypeError> {
    Type::try_from(&Field::new("", data_type.clone(), true)).map(|of| said(&of))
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

/// What DuckDB calls a type that Arrow has none for.
fn opaque(metadata: &str) -> Option<String> {
    let metadata: Json = serde_json::from_str(metadata).ok()?;
    let name = metadata.get("type_name")?.as_str().filter(|_| metadata["vendor_name"] == "DuckDB")?;
    Some(if name == "time_tz" { "TIME WITH TIME ZONE".to_owned() } else { name.to_uppercase() })
}

/// What the remote calls a type of its own that holds others: DuckDB's name, built of those of the types it holds.
fn remote_name(field: &Field) -> Option<String> {
    if let Ok(of) = Type::try_from(field) {
        return Some(of.to_string());
    }
    if field.extension_type_name().is_some() {
        return None;
    }
    Some(match field.data_type() {
        DataType::Map(entries, _) => {
            let DataType::Struct(parts) = entries.data_type() else { return None };
            let [key, value] = &parts[..] else { return None };
            format!("MAP({}, {})", remote_name(key)?, remote_name(value)?)
        }
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            format!("{}[]", remote_name(item)?)
        }
        DataType::Struct(fields) => {
            let field = |f: &Arc<Field>| Some(format!("\"{}\" {}", f.name().replace('"', "\"\""), remote_name(f)?));
            format!("STRUCT({})", fields.iter().map(field).collect::<Option<Vec<_>>>()?.join(", "))
        }
        _ => return None,
    })
}

impl Column {
    pub fn of(field: &Field) -> Result<Self, TypeError> {
        let metadata = field.extension_type_metadata().unwrap_or_default();
        let name = field.name().clone();
        let as_text = |name, remote, called: &str| {
            Ok(Self { name, data_type: Type::Text, remote, cast: true, unsupported: Some(called.to_owned()) })
        };
        match field.extension_type_name() {
            Some("arrow.uuid") => return as_text(name, nullable("uuid"), "UUID"),
            // Too large a number is an error there, and not another number.
            Some("arrow.opaque") if metadata.contains("\"hugeint\"") => {
                let (remote, data_type) = (named("HUGEINT"), Type::Decimal(Decimal::WHOLE));
                return Ok(Self { name, data_type, remote, cast: true, unsupported: None });
            }
            Some("arrow.opaque") => {
                if let Some(called) = opaque(metadata) {
                    return as_text(name, named(&called), &called);
                }
            }
            Some("n6k.duckdb_type") if metadata == UNSUPPORTED => {
                return as_text(name, nullable("string"), "n6k_unsupported");
            }
            Some("n6k.duckdb_type") => {
                if let Some(called) = enumeration(metadata) {
                    return as_text(name, named(&called), &called);
                }
            }
            _ => {}
        }
        match Type::try_from(field) {
            Ok(data_type) => Ok(Self { name, remote: said(&data_type), data_type, cast: false, unsupported: None }),
            Err(error) => match remote_name(field) {
                Some(called) => as_text(name, named(&called), &called),
                None => Err(error),
            },
        }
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
