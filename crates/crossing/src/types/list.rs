use n6k_fusion_core::types::Type;
use serde_json::{Value as Json, json};

use super::{InPlan, readable, said, substrait};

/// Its items'.
impl InPlan for Box<Type> {
    fn said(&self) -> Json {
        substrait("list", json!({ "type": said(self) }))
    }

    fn readable(&self) -> Json {
        substrait("list", json!({ "type": readable(self) }))
    }
}
