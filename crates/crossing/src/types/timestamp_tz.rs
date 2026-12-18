use n6k_fusion_core::types::{Type, TypeError};
use serde_json::{Value as Json, json};

use super::{InPlan, body, substrait};

pub(super) struct TimestampTz;

impl InPlan for TimestampTz {
    fn said(&self) -> Json {
        substrait("timestampTz", json!({}))
    }

    fn readable(&self) -> Json {
        substrait("precisionTimestampTz", json!({ "precision": 6 }))
    }
}

/// Deprecated, in microseconds: DataFusion refuses it.
pub(super) fn unread(node: &Json) -> Option<Result<Type, TypeError>> {
    body(node, "timestampTz").map(|_| Ok(Type::TimestampTz))
}
