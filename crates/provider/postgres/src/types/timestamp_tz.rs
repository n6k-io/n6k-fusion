use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, TimestampMicrosecondType};
use n6k_fusion_core::types::Type;
use tokio_postgres::types::Type as PgType;

use super::codec::{CodecResult, Items, each, fixed};
use super::moments::{postgres_timestamp, timestamp};
use super::{Base, Decoded, InPostgres};

pub(super) struct TimestampTz;

impl InPostgres for TimestampTz {
    fn from_base(base: &str, _: i32) -> Option<Base> {
        (base == "timestamptz").then(|| Base::plain(Type::TimestampTz, "timestamptz"))
    }

    fn decode(sent: &PgType, _: &DataType, values: &[Option<&[u8]>]) -> Option<Decoded> {
        let decoded = || {
            let moments = each(values, |v| timestamp(i64::from_be_bytes(fixed(v)?)))?;
            Ok(Arc::new(TimestampMicrosecondArray::from(moments).with_timezone("UTC")) as ArrayRef)
        };
        (*sent == PgType::TIMESTAMPTZ).then(decoded)
    }

    fn sendable(&self) -> Option<Type> {
        Some(Type::TimestampTz)
    }

    fn encode<'a>(&self, values: &'a dyn Array) -> CodecResult<Items<'a>> {
        let moments = values.as_primitive::<TimestampMicrosecondType>().iter();
        let of = (PgType::TIMESTAMPTZ_ARRAY, PgType::TIMESTAMPTZ);
        Ok(Items::new(of, moments, |v| Ok(postgres_timestamp(v)?.to_be_bytes().to_vec())))
    }
}
