use datafusion::arrow::array::{ArrayRef, AsArray};
use datafusion::arrow::datatypes::{Int8Type, Int16Type, Int32Type, Int64Type};
use n6k_fusion_core::types::{Int, Type};
use serde_json::{Value as Json, json};

use super::{InPlan, literal, named, substrait};

impl InPlan for Int {
    fn said(&self) -> Json {
        match self {
            Self::I8 | Self::I16 | Self::I32 | Self::I64 => self.readable(),
            Self::U8 | Self::U16 | Self::U32 | Self::U64 | Self::I128 | Self::U128 => {
                named(&Type::Int(*self).to_string())
            }
        }
    }

    fn readable(&self) -> Json {
        let unsigned = json!({ "typeVariationReference": 1 });
        match self {
            Self::I8 => substrait("i8", json!({})),
            Self::I16 => substrait("i16", json!({})),
            Self::I32 => substrait("i32", json!({})),
            Self::I64 => substrait("i64", json!({})),
            Self::U8 => substrait("i8", unsigned),
            Self::U16 => substrait("i16", unsigned),
            Self::U32 => substrait("i32", unsigned),
            Self::U64 => substrait("i64", unsigned),
            Self::I128 | Self::U128 => self.said(),
        }
    }

    fn literal(&self, value: &ArrayRef) -> Option<Json> {
        Some(match self {
            Self::I8 => literal("i8", value.as_primitive::<Int8Type>().value(0).into()),
            Self::I16 => literal("i16", value.as_primitive::<Int16Type>().value(0).into()),
            Self::I32 => literal("i32", value.as_primitive::<Int32Type>().value(0).into()),
            Self::I64 => literal("i64", value.as_primitive::<Int64Type>().value(0).to_string().into()),
            Self::U8 | Self::U16 | Self::U32 | Self::U64 | Self::I128 | Self::U128 => return None,
        })
    }
}
