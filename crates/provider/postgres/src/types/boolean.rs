use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray};
use datafusion::arrow::datatypes::DataType;
use n6k_fusion_core::types::Type;
use tokio_postgres::types::Type as PgType;

use super::codec::{CodecResult, Items, each, fixed};
use super::{Base, Decoded, InPostgres};

pub(super) struct Boolean;

impl InPostgres for Boolean {
    fn from_base(base: &str, _: i32) -> Option<Base> {
        (base == "bool").then(|| Base::plain(Type::Boolean, "boolean"))
    }

    fn decode(sent: &PgType, _: &DataType, values: &[Option<&[u8]>]) -> Option<Decoded> {
        let decoded = || Ok(Arc::new(BooleanArray::from(each(values, |v| Ok(fixed::<1>(v)? != [0]))?)) as ArrayRef);
        (*sent == PgType::BOOL).then(decoded)
    }

    fn sendable(&self) -> Option<Type> {
        Some(Type::Boolean)
    }

    fn encode<'a>(&self, values: &'a dyn Array) -> CodecResult<Items<'a>> {
        let of = (PgType::BOOL_ARRAY, PgType::BOOL);
        Ok(Items::new(of, values.as_boolean().iter(), |v| Ok(vec![u8::from(v)])))
    }
}
