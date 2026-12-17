use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Date32Array};
use datafusion::arrow::datatypes::{DataType, Date32Type};
use n6k_fusion_core::types::Type;
use tokio_postgres::types::Type as PgType;

use super::codec::{CodecResult, Items, each, fixed};
use super::moments::{date, postgres_date};
use super::{Base, Decoded, InPostgres};

pub(super) struct Date;

impl InPostgres for Date {
    fn from_base(base: &str, _: i32) -> Option<Base> {
        (base == "date").then(|| Base::plain(Type::Date, "date"))
    }

    fn decode(sent: &PgType, _: &DataType, values: &[Option<&[u8]>]) -> Option<Decoded> {
        let decoded = || {
            let days = each(values, |v| date(i32::from_be_bytes(fixed(v)?)))?;
            Ok(Arc::new(Date32Array::from(days)) as ArrayRef)
        };
        (*sent == PgType::DATE).then(decoded)
    }

    fn sendable(&self) -> Option<Type> {
        Some(Type::Date)
    }

    fn encode<'a>(&self, values: &'a dyn Array) -> CodecResult<Items<'a>> {
        let days = values.as_primitive::<Date32Type>().iter();
        Ok(Items::new((PgType::DATE_ARRAY, PgType::DATE), days, |v| Ok(postgres_date(v)?.to_be_bytes().to_vec())))
    }
}
