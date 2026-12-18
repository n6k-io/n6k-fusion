use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray, make_array};
use datafusion::arrow::datatypes::DataType;
use n6k_fusion_core::types::Type;
use tokio_postgres::types::Type as PgType;

use super::codec::{CodecResult, Items, each, fixed};
use super::{Base, Decoded, InPostgres};

pub(super) struct Bit;

impl InPostgres for Bit {
    fn from_base(base: &str, _: i32) -> Option<Base> {
        matches!(base, "bit" | "varbit").then(|| Base::plain(Type::Bit, "varbit"))
    }

    /// How many bits, then the bits, high first.
    fn decode(sent: &PgType, _: &DataType, values: &[Option<&[u8]>]) -> Option<Decoded> {
        let decoded = || {
            let texts = each(values, |v| {
                let (count, bytes) = v.split_at_checked(4).ok_or("a truncated bit string")?;
                let count = usize::try_from(i32::from_be_bytes(fixed(count)?)).map_err(|e| e.to_string())?;
                let bits = bytes
                    .iter()
                    .flat_map(|byte| (0..8).rev().map(move |at| if byte >> at & 1 == 1 { '1' } else { '0' }));
                Ok(bits.take(count).collect::<String>())
            })?;
            Ok(Arc::new(StringArray::from(texts)) as ArrayRef)
        };
        matches!(*sent, PgType::BIT | PgType::VARBIT).then(decoded)
    }

    fn sendable(&self) -> Option<Type> {
        Some(Type::Bit)
    }

    /// DataFusion writes no cast to it in SQL.
    fn constant_as_text(&self, value: &dyn Array) -> CodecResult<Option<String>> {
        Ok(Type::Bit.write_constant(&make_array(value.to_data())))
    }

    fn encode<'a>(&self, values: &'a dyn Array) -> CodecResult<Items<'a>> {
        let texts = values.as_string::<i32>().iter();
        Ok(Items::new((PgType::VARBIT_ARRAY, PgType::VARBIT), texts, |text| Ok(postgres_bits(text))))
    }
}

fn postgres_bits(text: &str) -> Vec<u8> {
    let mut raw = (text.len() as i32).to_be_bytes().to_vec();
    raw.extend(text.as_bytes().chunks(8).map(|byte| {
        byte.iter().chain(std::iter::repeat(&b'0')).take(8).fold(0u8, |made, bit| made << 1 | u8::from(*bit == b'1'))
    }));
    raw
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn as_postgres_holds_it() {
        assert_eq!(postgres_bits("10110"), [0, 0, 0, 5, 0b1011_0000]);
        assert_eq!(postgres_bits("100000001"), [0, 0, 0, 9, 0b1000_0000, 0b1000_0000]);
    }
}
