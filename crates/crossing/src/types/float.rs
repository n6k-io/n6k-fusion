use datafusion::arrow::array::{ArrayRef, AsArray};
use datafusion::arrow::datatypes::{Float32Type, Float64Type};
use n6k_fusion_core::types::Float;
use serde_json::{Value as Json, json};

use super::{InPlan, literal, substrait};

impl InPlan for Float {
    fn said(&self) -> Json {
        match self {
            Self::F32 => substrait("fp32", json!({})),
            Self::F64 => substrait("fp64", json!({})),
        }
    }

    fn literal(&self, value: &ArrayRef) -> Option<Json> {
        Some(match self {
            Self::F32 => {
                literal("fp32", Some(value.as_primitive::<Float32Type>().value(0)).filter(|v| v.is_finite())?.into())
            }
            Self::F64 => {
                literal("fp64", Some(value.as_primitive::<Float64Type>().value(0)).filter(|v| v.is_finite())?.into())
            }
        })
    }
}
