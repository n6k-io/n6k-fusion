use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int16Array, Int32Array, Int64Array};
use datafusion::arrow::datatypes::{DataType, Int16Type, Int32Type, Int64Type};
use n6k_fusion_core::types::{Decimal, Int, Type};
use tokio_postgres::types::Type as PgType;

use super::codec::{CodecResult, Items, each, fixed, not_written};
use super::{Base, Decoded, InPostgres};

impl InPostgres for Int {
    fn from_base(base: &str, _: i32) -> Option<Base> {
        match base {
            "int2" => Some(Base::plain(Type::Int(Self::I16), "smallint")),
            "int4" => Some(Base::plain(Type::Int(Self::I32), "integer")),
            "int8" => Some(Base::plain(Type::Int(Self::I64), "bigint")),
            _ => None,
        }
    }

    fn decode(sent: &PgType, _: &DataType, values: &[Option<&[u8]>]) -> Option<Decoded> {
        let decoded = || -> CodecResult<Option<ArrayRef>> {
            Ok(Some(match *sent {
                PgType::INT2 => Arc::new(Int16Array::from(each(values, |v| Ok(i16::from_be_bytes(fixed(v)?)))?)),
                PgType::INT4 => Arc::new(Int32Array::from(each(values, |v| Ok(i32::from_be_bytes(fixed(v)?)))?)),
                PgType::INT8 => Arc::new(Int64Array::from(each(values, |v| Ok(i64::from_be_bytes(fixed(v)?)))?)),
                _ => return Ok(None),
            }))
        };
        decoded().transpose()
    }

    fn sendable(&self) -> Option<Type> {
        Some(match self {
            Self::I8 | Self::U8 | Self::I16 => Type::Int(Self::I16),
            Self::U16 | Self::I32 => Type::Int(Self::I32),
            Self::U32 | Self::I64 => Type::Int(Self::I64),
            Self::U64 => Type::Decimal(Decimal::new(20, 0).expect("a size there is")),
            Self::I128 | Self::U128 => Type::Decimal(Decimal::new(39, 0).expect("a size there is")),
        })
    }

    fn encode<'a>(&self, values: &'a dyn Array) -> CodecResult<Items<'a>> {
        macro_rules! big_endian {
            ($type:ty, $array:ident, $element:ident) => {
                Items::new((PgType::$array, PgType::$element), values.as_primitive::<$type>().iter(), |v| {
                    Ok(v.to_be_bytes().to_vec())
                })
            };
        }
        Ok(match self {
            Self::I16 => big_endian!(Int16Type, INT2_ARRAY, INT2),
            Self::I32 => big_endian!(Int32Type, INT4_ARRAY, INT4),
            Self::I64 => big_endian!(Int64Type, INT8_ARRAY, INT8),
            Self::I8 | Self::U8 | Self::U16 | Self::U32 | Self::U64 | Self::I128 | Self::U128 => {
                return not_written(values.data_type());
            }
        })
    }
}
