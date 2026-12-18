use datafusion::arrow::array::{ArrayRef, AsArray};
use datafusion::arrow::datatypes::{Float32Type, Float64Type};
use n6k_fusion_core::types::{Float, Type};
use serde_json::{Value as Json, json};

use super::{InPlan, literal, named, substrait};

impl InPlan for Float {
    fn said(&self) -> Json {
        match self {
            Self::F16 => named(&Type::Float(*self).to_string()),
            Self::F32 => substrait("fp32", json!({})),
            Self::F64 => substrait("fp64", json!({})),
        }
    }

    /// A client has none of 16 bits: a `FLOAT` holds each.
    fn to_client(&self) -> Option<Type> {
        (*self == Self::F16).then_some(Type::Float(Self::F32))
    }

    fn on_wire(&self) -> Option<Type> {
        self.to_client()
    }

    fn literal(&self, value: &ArrayRef) -> Option<Json> {
        Some(match self {
            Self::F16 => return None,
            Self::F32 => {
                literal("fp32", Some(value.as_primitive::<Float32Type>().value(0)).filter(|v| v.is_finite())?.into())
            }
            Self::F64 => {
                literal("fp64", Some(value.as_primitive::<Float64Type>().value(0)).filter(|v| v.is_finite())?.into())
            }
        })
    }
}
