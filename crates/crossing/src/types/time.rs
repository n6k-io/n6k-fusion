use n6k_fusion_core::types::{Type, TypeError};
use serde_json::{Value as Json, json};

use super::{InPlan, body, substrait};

pub(super) struct Time;

impl InPlan for Time {
    fn said(&self) -> Json {
        substrait("time", json!({}))
    }

    fn readable(&self) -> Json {
        substrait("precisionTime", json!({ "precision": 6, "typeVariationReference": 1 }))
    }
}

/// Deprecated, in microseconds: DataFusion refuses it.
pub(super) fn unread(node: &Json) -> Option<Result<Type, TypeError>> {
    body(node, "time").map(|_| Ok(Type::Time))
}
