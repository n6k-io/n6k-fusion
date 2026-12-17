use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, TimeUnit, TimestampMicrosecondType};
use n6k_fusion_core::types::Type;
use tokio_postgres::types::Type as PgType;

use super::codec::{CodecResult, Items, each, fixed, not_written};
use super::moments::{postgres_timestamp, timestamp};
use super::{Base, Decoded, InPostgres};

impl InPostgres for TimeUnit {
    fn from_base(base: &str, _: i32) -> Option<Base> {
        (base == "timestamp").then(|| Base::plain(Type::Timestamp(Self::Microsecond), "timestamp"))
    }

    fn decode(sent: &PgType, _: &DataType, values: &[Option<&[u8]>]) -> Option<Decoded> {
        let decoded = || {
            let moments = each(values, |v| timestamp(i64::from_be_bytes(fixed(v)?)))?;
            Ok(Arc::new(TimestampMicrosecondArray::from(moments)) as ArrayRef)
        };
        (*sent == PgType::TIMESTAMP).then(decoded)
    }

    fn sendable(&self) -> Option<Type> {
        Some(Type::Timestamp(Self::Microsecond))
    }

    fn encode<'a>(&self, values: &'a dyn Array) -> CodecResult<Items<'a>> {
        if *self != Self::Microsecond {
            return not_written(values.data_type());
        }
        let moments = values.as_primitive::<TimestampMicrosecondType>().iter();
        let of = (PgType::TIMESTAMP_ARRAY, PgType::TIMESTAMP);
        Ok(Items::new(of, moments, |v| Ok(postgres_timestamp(v)?.to_be_bytes().to_vec())))
    }
}
