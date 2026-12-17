use n6k_fusion_core::types::{Int, Type};
use serde_json::{Value as Json, json};

use super::{InPlan, named, substrait};

impl InPlan for Int {
    fn said(&self) -> Json {
        match self {
            Self::I8 | Self::I16 | Self::I32 | Self::I64 => self.readable(),
            Self::U8 | Self::U16 | Self::U32 | Self::U64 => named(&Type::Int(*self).to_string()),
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
        }
    }
}
