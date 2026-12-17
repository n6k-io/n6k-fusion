use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, ListArray};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::datatypes::{DataType, Field};
use n6k_fusion_core::types::Type;
use tokio_postgres::types::{Kind, Type as PgType};

use super::codec::{CodecResult, Items, fixed, not_written};
use super::{Base, Decoded, InPostgres, decode, of_base, sendable};

/// Its items'.
impl InPostgres for Box<Type> {
    /// One of items that are read through a cast is not read as a list.
    fn from_base(base: &str, modifier: i32) -> Option<Base> {
        let item = of_base(base.strip_prefix('_')?, modifier)?;
        item.cast.is_none().then(|| Base { of: Type::List(Self::new(item.of)), cast: None, name: None })
    }

    fn decode(sent: &PgType, wanted: &DataType, values: &[Option<&[u8]>]) -> Option<Decoded> {
        let Kind::Array(element) = sent.kind() else {
            return None;
        };
        let wanted = match wanted {
            DataType::List(field) => field.data_type(),
            other => other,
        };
        Some(decode_lists(element, wanted, values))
    }

    fn sendable(&self) -> Option<Type> {
        Some(Type::List(Self::new(sendable(self)?)))
    }

    /// They go as their items, and the rows those are of (`write::Arrays`).
    fn encode<'a>(&self, values: &'a dyn Array) -> CodecResult<Items<'a>> {
        not_written(values.data_type())
    }
}

/// Binary arrays: dimensions, flags, element type; per dimension its length and lower bound; then each
/// element's length (-1 for null) and bytes.
fn decode_lists(element: &PgType, wanted: &DataType, values: &[Option<&[u8]>]) -> CodecResult<ArrayRef> {
    let truncated = || "a truncated array".to_owned();
    let int = |raw: &[u8], at: usize| -> CodecResult<i32> {
        Ok(i32::from_be_bytes(fixed(raw.get(at..at + 4).ok_or_else(truncated)?)?))
    };
    let mut elements: Vec<Option<&[u8]>> = Vec::new();
    let mut lengths = Vec::with_capacity(values.len());
    for value in values {
        let Some(raw) = *value else {
            lengths.push(0);
            continue;
        };
        let count = match int(raw, 0)? {
            0 => 0,
            1 => usize::try_from(int(raw, 12)?).map_err(|_| truncated())?,
            dimensions => return Err(format!("an array of {dimensions} dimensions; n6k-fusion reads one")),
        };
        let mut at = 20;
        for _ in 0..count {
            let length = int(raw, at)?;
            at += 4;
            if length < 0 {
                elements.push(None);
                continue;
            }
            let end = at + length as usize;
            elements.push(Some(raw.get(at..end).ok_or_else(truncated)?));
            at = end;
        }
        lengths.push(count);
    }
    let items = decode(element, wanted, &elements)?;
    let field = Arc::new(Field::new("item", items.data_type().clone(), true));
    let nulls = NullBuffer::from(values.iter().map(Option::is_some).collect::<Vec<_>>());
    ListArray::try_new(field, OffsetBuffer::from_lengths(lengths), items, Some(nulls))
        .map(|a| Arc::new(a) as ArrayRef)
        .map_err(|e| e.to_string())
}
