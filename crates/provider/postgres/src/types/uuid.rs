use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, FixedSizeBinaryArray};
use datafusion::arrow::datatypes::DataType;
use n6k_fusion_core::types::Type;
use tokio_postgres::types::Type as PgType;

use super::codec::{CodecResult, Items, each, fixed};
use super::{Base, Decoded, InPostgres};

pub(super) struct Uuid;

impl InPostgres for Uuid {
    fn from_base(base: &str, _: i32) -> Option<Base> {
        (base == "uuid").then(|| Base::plain(Type::Uuid, "uuid"))
    }

    fn decode(sent: &PgType, _: &DataType, values: &[Option<&[u8]>]) -> Option<Decoded> {
        let decoded = || {
            let uuids = each(values, fixed::<16>)?;
            let uuids = FixedSizeBinaryArray::try_from_sparse_iter_with_size(uuids.into_iter(), 16);
            Ok(Arc::new(uuids.map_err(|e| e.to_string())?) as ArrayRef)
        };
        (*sent == PgType::UUID).then(decoded)
    }

    fn sendable(&self) -> Option<Type> {
        Some(Type::Uuid)
    }

    /// DataFusion casts to no 16 bytes in SQL.
    fn constant_as_text(&self, value: &dyn Array) -> CodecResult<Option<String>> {
        Ok(Type::Uuid.write_constant(&datafusion::arrow::array::make_array(value.to_data())))
    }

    fn encode<'a>(&self, values: &'a dyn Array) -> CodecResult<Items<'a>> {
        let uuids = values.as_fixed_size_binary().iter();
        Ok(Items::new((PgType::UUID_ARRAY, PgType::UUID), uuids, |v| Ok(v.to_vec())))
    }
}
