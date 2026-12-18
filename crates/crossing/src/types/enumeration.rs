use base64::Engine;
use n6k_fusion_core::types::{Labels, Type};
use serde_json::Value as Json;

use super::{InPlan, named};

/// How DuckDB serializes an `ENUM`'s type up to how many labels it has.
const BEFORE: &[u8] = &[100, 0, 104, 101, 0, 1, 100, 0, 6, 200, 0];

impl InPlan for Labels {
    /// Substrait has none.
    fn said(&self) -> Json {
        named(&Type::Enum(self.clone()).to_string())
    }

    /// A client sends and reads an `ENUM`'s labels.
    fn on_wire(&self) -> Option<Type> {
        Some(Type::Text)
    }

    fn duckdb_type(&self) -> Option<String> {
        let mut bytes = BEFORE.to_vec();
        let labels: Vec<&String> = self.iter().collect();
        number(&mut bytes, labels.len());
        bytes.extend([201, 0]);
        number(&mut bytes, labels.len());
        for label in labels {
            number(&mut bytes, label.len());
            bytes.extend(label.as_bytes());
        }
        bytes.extend([255, 255, 255, 255]);
        Some(base64::engine::general_purpose::STANDARD.encode(bytes))
    }
}

fn number(bytes: &mut Vec<u8>, mut number: usize) {
    loop {
        let low = (number & 127) as u8;
        number >>= 7;
        if number == 0 {
            bytes.push(low);
            return;
        }
        bytes.push(low | 128);
    }
}

/// The `ENUM` DuckDB serialized as `encoded`; `None` if it is another type.
pub fn of_duckdb_type(encoded: &str) -> Option<Type> {
    let bytes = base64::engine::general_purpose::STANDARD.decode(encoded).ok()?;
    let mut rest = bytes.strip_prefix(BEFORE)?;
    let read = |rest: &mut &[u8]| -> Option<usize> {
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
    let count = read(&mut rest)?;
    rest = rest.strip_prefix(&[201, 0])?;
    if read(&mut rest)? != count {
        return None;
    }
    let mut labels = Vec::new();
    for _ in 0..count {
        let length = read(&mut rest)?;
        let (label, after) = rest.split_at_checked(length)?;
        labels.push(std::str::from_utf8(label).ok()?.to_owned());
        rest = after;
    }
    (rest == [255, 255, 255, 255]).then(|| Labels::new(labels).map(Type::Enum)).flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_written_as_duckdb_writes_it() {
        let ab = Labels::new(vec!["a".to_owned(), "b".to_owned()]).unwrap();
        assert_eq!(ab.duckdb_type().as_deref(), Some("ZABoZQABZAAGyAACyQACAWEBYv////8="));
        assert_eq!(of_duckdb_type("ZABoZQABZAAGyAACyQACAWEBYv////8="), Some(Type::Enum(ab)));
        assert_eq!(of_duckdb_type("ZABoZQABZAAGyAACyQACAWEBYg=="), None);
        assert_eq!(of_duckdb_type(""), None);
    }

    #[test]
    fn is_read_as_written() {
        let labels: Vec<String> = (0..200).map(|i| format!("l{i}")).collect();
        let levels = Labels::new(labels).unwrap();
        let written = levels.duckdb_type().unwrap();
        assert_eq!(of_duckdb_type(&written), Some(Type::Enum(levels)));
    }
}
