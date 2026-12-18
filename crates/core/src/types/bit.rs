use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, BinaryArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Field};

use super::definition::{Definition, strict};
use super::duckdb::{opaque, opaque_field};
use super::{Type, TypeError};

/// A string of bits, held as its text of `0`s and `1`s.
pub(super) struct Bit;

const EXTENSION: &str = "n6k.bit";

impl Definition for Bit {
    fn from_arrow(_held: &DataType) -> Option<Result<Type, TypeError>> {
        None
    }

    fn from_extension(name: &str, metadata: Option<&str>, held: &DataType) -> Option<Type> {
        let own = name == EXTENSION && *held == DataType::Utf8;
        let duckdb = opaque(name, metadata).as_deref() == Some("bit") && *held == DataType::Binary;
        (own || duckdb).then_some(Type::Bit)
    }

    fn from_name(name: &str) -> Option<Type> {
        ["BIT", "BITSTRING"].iter().any(|own| name.eq_ignore_ascii_case(own)).then_some(Type::Bit)
    }

    fn arrow(&self) -> DataType {
        DataType::Utf8
    }

    fn name(&self) -> String {
        "BIT".to_owned()
    }

    fn extension(&self) -> Option<&'static str> {
        Some(EXTENSION)
    }

    /// Of one length, bit by bit.
    fn is_comparable(&self) -> bool {
        true
    }

    fn takes(&self, from: &Type) -> bool {
        *from == Type::Text
    }

    /// DuckDB's own bytes.
    fn plain(&self, values: &ArrayRef) -> Option<ArrayRef> {
        if *values.data_type() != DataType::Binary {
            return Some(Arc::clone(values));
        }
        let texts = values.as_binary::<i32>().iter().map(|bytes| bytes.map_or(Some(None), |b| of_duckdb(b).map(Some)));
        Some(Arc::new(texts.collect::<Option<StringArray>>()?))
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        let Type::Text = from else { return None };
        let texts = strict(values, &DataType::Utf8)?;
        let is_bits = |text: &str| !text.is_empty() && text.bytes().all(|b| b == b'0' || b == b'1');
        texts.as_string::<i32>().iter().flatten().all(is_bits).then_some(texts)
    }

    fn as_text(&self, values: &ArrayRef) -> Option<ArrayRef> {
        strict(values, &DataType::Utf8)
    }

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        Some(value.as_string_opt::<i32>()?.value(0).to_owned())
    }

    fn duckdb_field(&self, name: &str, nullable: bool) -> Option<Field> {
        Some(opaque_field(name, nullable, DataType::Binary, "bit"))
    }

    fn to_duckdb(&self, values: &ArrayRef) -> Option<Result<ArrayRef, TypeError>> {
        let Some(texts) = values.as_string_opt::<i32>() else {
            return Some(Err(TypeError::DoesNotFit(Type::Bit)));
        };
        Some(Ok(Arc::new(texts.iter().map(|text| text.map(duckdb)).collect::<BinaryArray>())))
    }
}

/// DuckDB's: how many bits of the first byte are padding, then the bits, high first, the padding set.
fn duckdb(text: &str) -> Vec<u8> {
    let padding = (8 - text.len() % 8) % 8;
    let bits = std::iter::repeat_n(true, padding).chain(text.bytes().map(|b| b == b'1'));
    let mut made = vec![padding as u8];
    let bits: Vec<bool> = bits.collect();
    made.extend(bits.chunks(8).map(|byte| byte.iter().fold(0u8, |made, bit| made << 1 | u8::from(*bit))));
    made
}

fn of_duckdb(bytes: &[u8]) -> Option<String> {
    let (padding, bytes) = bytes.split_first()?;
    let bits = bytes.iter().flat_map(|byte| (0..8).rev().map(move |at| if byte >> at & 1 == 1 { '1' } else { '0' }));
    Some(bits.skip(usize::from(*padding)).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn as_duckdb_holds_it() {
        assert_eq!(duckdb("101"), [5, 0b1111_1101]);
        assert_eq!(duckdb("10000000"), [0, 0b1000_0000]);
        assert_eq!(duckdb("110000000"), [7, 0b1111_1111, 0b1000_0000]);
        for text in ["1", "0", "101", "10000000", "110000000", "0000000000000001"] {
            assert_eq!(of_duckdb(&duckdb(text)).as_deref(), Some(text));
        }
    }
}
