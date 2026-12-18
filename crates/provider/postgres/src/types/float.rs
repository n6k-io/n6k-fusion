use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float32Array, Float64Array};
use datafusion::arrow::datatypes::{DataType, Float32Type, Float64Type};
use n6k_fusion_core::types::{Float, Type};
use tokio_postgres::types::Type as PgType;

use super::codec::{CodecResult, Items, each, fixed, not_written};
use super::{Base, Decoded, InPostgres};

impl InPostgres for Float {
    fn from_base(base: &str, _: i32) -> Option<Base> {
        match base {
            "float4" => Some(Base::plain(Type::Float(Self::F32), "real")),
            "float8" => Some(Base::plain(Type::Float(Self::F64), "double precision")),
            _ => None,
        }
    }

    fn decode(sent: &PgType, _: &DataType, values: &[Option<&[u8]>]) -> Option<Decoded> {
        let decoded = || -> CodecResult<Option<ArrayRef>> {
            Ok(Some(match *sent {
                PgType::FLOAT4 => Arc::new(Float32Array::from(each(values, |v| Ok(f32::from_be_bytes(fixed(v)?)))?)),
                PgType::FLOAT8 => Arc::new(Float64Array::from(each(values, |v| Ok(f64::from_be_bytes(fixed(v)?)))?)),
                _ => return Ok(None),
            }))
        };
        decoded().transpose()
    }

    fn sendable(&self) -> Option<Type> {
        Some(Type::Float((*self).max(Self::F32)))
    }

    fn encode<'a>(&self, values: &'a dyn Array) -> CodecResult<Items<'a>> {
        Ok(match self {
            Self::F16 => return not_written(values.data_type()),
            Self::F32 => {
                let values = values.as_primitive::<Float32Type>().iter();
                Items::new((PgType::FLOAT4_ARRAY, PgType::FLOAT4), values, |v| Ok(v.to_be_bytes().to_vec()))
            }
            Self::F64 => {
                let values = values.as_primitive::<Float64Type>().iter();
                Items::new((PgType::FLOAT8_ARRAY, PgType::FLOAT8), values, |v| Ok(v.to_be_bytes().to_vec()))
            }
        })
    }

    /// DataFusion's `inf` is a name.
    fn constant(&self, value: &dyn Array) -> CodecResult<Option<String>> {
        let float = match self {
            Self::F16 => return Ok(None),
            Self::F32 => value.as_primitive::<Float32Type>().value(0).into(),
            Self::F64 => value.as_primitive::<Float64Type>().value(0),
        };
        Ok((!float.is_finite()).then(|| float.to_string()))
    }
}
