use n6k_fusion_core::types::{Type, TypeError};
use serde_json::{Value as Json, json};

use super::{InPlan, body, named, substrait};

pub(super) struct Uuid;

impl InPlan for Uuid {
    fn said(&self) -> Json {
        substrait("uuid", json!({}))
    }

    /// DataFusion's reader has no `uuid`: by name, it is labelled as one (`Reader::consume_type_metadata`).
    fn readable(&self) -> Json {
        named(&Type::Uuid.to_string())
    }
}

/// DataFusion's reader has none.
pub(super) fn unread(node: &Json) -> Option<Result<Type, TypeError>> {
    body(node, "uuid").map(|_| Ok(Type::Uuid))
}
