use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Time64MicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Time64MicrosecondType};
use n6k_fusion_core::types::Type;
use tokio_postgres::types::Type as PgType;

use super::codec::{CodecResult, Items, each, fixed};
use super::{Base, Decoded, InPostgres};

pub(super) struct Time;

impl InPostgres for Time {
    fn from_base(base: &str, _: i32) -> Option<Base> {
        (base == "time").then(|| Base::plain(Type::Time, "time"))
    }

    fn decode(sent: &PgType, _: &DataType, values: &[Option<&[u8]>]) -> Option<Decoded> {
        let decoded = || {
            let micros = each(values, |v| Ok(i64::from_be_bytes(fixed(v)?)))?;
            Ok(Arc::new(Time64MicrosecondArray::from(micros)) as ArrayRef)
        };
        (*sent == PgType::TIME).then(decoded)
    }

    fn sendable(&self) -> Option<Type> {
        Some(Type::Time)
    }

    fn encode<'a>(&self, values: &'a dyn Array) -> CodecResult<Items<'a>> {
        let micros = values.as_primitive::<Time64MicrosecondType>().iter();
        Ok(Items::new((PgType::TIME_ARRAY, PgType::TIME), micros, |v| Ok(v.to_be_bytes().to_vec())))
    }
}
