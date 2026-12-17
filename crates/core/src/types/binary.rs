use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, BinaryArray};
use datafusion::arrow::datatypes::DataType;

use super::definition::{Definition, strict};
use super::{Type, TypeError};

pub(super) struct Binary;

impl Definition for Binary {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        let is = matches!(
            held,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_)
        );
        is.then_some(Ok(Type::Binary))
    }

    fn from_name(name: &str) -> Option<Type> {
        name.eq_ignore_ascii_case("BLOB").then_some(Type::Binary)
    }

    fn arrow(&self) -> DataType {
        DataType::Binary
    }

    fn name(&self) -> String {
        "BLOB".to_owned()
    }

    fn plain(&self, values: &ArrayRef) -> Option<ArrayRef> {
        match values.data_type() {
            DataType::FixedSizeBinary(_) => strict(values, &DataType::Binary),
            _ => Some(Arc::clone(values)),
        }
    }

    /// Each byte as `\xNN`.
    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        Some(value.as_binary_opt::<i32>()?.value(0).iter().map(|byte| format!("\\x{byte:02X}")).collect())
    }

    fn read_constant(&self, text: &ArrayRef) -> Option<ArrayRef> {
        Some(Arc::new(BinaryArray::from(vec![unescaped(text.as_string_opt::<i32>()?.value(0))?.as_slice()])))
    }
}

/// The bytes a text with `\xNN` escapes stands for.
fn unescaped(text: &str) -> Option<Vec<u8>> {
    let mut bytes = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let [first, after @ ..] = rest {
        if *first != b'\\' {
            bytes.push(*first);
            rest = after;
            continue;
        }
        let hex = after.strip_prefix(b"x")?.get(..2).filter(|hex| hex.iter().all(u8::is_ascii_hexdigit))?;
        bytes.push(u8::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()?);
        rest = &after[3..];
    }
    Some(bytes)
}
