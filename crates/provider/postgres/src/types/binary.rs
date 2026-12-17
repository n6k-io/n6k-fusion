use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray, BinaryArray};
use datafusion::arrow::datatypes::DataType;
use n6k_fusion_core::types::Type;
use tokio_postgres::types::Type as PgType;

use super::codec::{CodecResult, Items};
use super::{Base, Decoded, InPostgres};

pub(super) struct Binary;

impl InPostgres for Binary {
    fn from_base(base: &str, _: i32) -> Option<Base> {
        (base == "bytea").then(|| Base::plain(Type::Binary, "bytea"))
    }

    fn decode(sent: &PgType, _: &DataType, values: &[Option<&[u8]>]) -> Option<Decoded> {
        (*sent == PgType::BYTEA).then(|| Ok(Arc::new(BinaryArray::from_iter(values.iter().copied())) as _))
    }

    fn sendable(&self) -> Option<Type> {
        Some(Type::Binary)
    }

    fn encode<'a>(&self, values: &'a dyn Array) -> CodecResult<Items<'a>> {
        let of = (PgType::BYTEA_ARRAY, PgType::BYTEA);
        Ok(Items::new(of, values.as_binary::<i32>().iter(), |v| Ok(v.to_vec())))
    }

    /// DataFusion's `X'…'` is a bit string.
    fn constant(&self, value: &dyn Array) -> CodecResult<Option<String>> {
        let hex: String = value.as_binary::<i32>().value(0).iter().map(|b| format!("{b:02x}")).collect();
        Ok(Some(format!("\\x{hex}")))
    }
}
