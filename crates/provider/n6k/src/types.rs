//! A remote table's columns: what the remote has them as, and what they are served as.

use base64::Engine;
use datafusion::arrow::datatypes::{DataType, Field};
use n6k_fusion_core::types::{Decimal, Type, TypeError};
use n6k_fusion_crossing::types::{named, said};
use serde_json::{Value as Json, json};

pub struct Column {
    pub name: String,
    pub data_type: Type,
    /// In a plan, exactly as the remote has it: it refuses a read that names another.
    pub remote: Json,
    /// It is read through a cast to `data_type`.
    pub cast: bool,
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

impl Column {
    pub fn of(field: &Field) -> Result<Self, TypeError> {
        let metadata = field.extension_type_metadata().unwrap_or_default();
        let through = match field.extension_type_name() {
            Some("arrow.uuid") => Some((nullable("uuid"), Type::Text)),
            // Too large a number is an error there, and not another number.
            Some("arrow.opaque") if metadata.contains("\"hugeint\"") => {
                Some((named("HUGEINT"), Type::Decimal(Decimal::new(38, 0).expect("a size there is"))))
            }
            Some("n6k.duckdb_type") => enumeration(metadata).map(|of| (named(&of), Type::Text)),
            _ => None,
        };
        let name = field.name().clone();
        Ok(match through {
            Some((remote, data_type)) => Self { name, data_type, remote, cast: true },
            None => {
                let data_type = Type::try_from(field)?;
                Self { name, remote: said(&data_type), data_type, cast: false }
            }
        })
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
