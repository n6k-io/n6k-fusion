use n6k_fusion_core::types::Float;
use serde_json::{Value as Json, json};

use super::{InPlan, substrait};

impl InPlan for Float {
    fn said(&self) -> Json {
        match self {
            Self::F32 => substrait("fp32", json!({})),
            Self::F64 => substrait("fp64", json!({})),
        }
    }
}
