use crate::types::{Type, TypeError};
use serde_json::{Value as Json, json};

use super::{InPlan, body, substrait};

pub(super) struct Uuid;

impl InPlan for Uuid {
    fn said(&self) -> Json {
        substrait("uuid", json!({}))
    }
}

/// DataFusion's reader has none.
pub(super) fn unread(node: &Json) -> Option<Result<Type, TypeError>> {
    body(node, "uuid").map(|_| Ok(Type::Uuid))
}
