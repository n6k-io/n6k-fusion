use n6k_fusion_core::types::Type;
use serde_json::{Value as Json, json};

use super::{InPlan, readable, said, substrait, to_client};

/// Its items'.
impl InPlan for Box<Type> {
    fn said(&self) -> Json {
        substrait("list", json!({ "type": said(self) }))
    }

    fn readable(&self) -> Json {
        substrait("list", json!({ "type": readable(self) }))
    }

    fn to_client(&self) -> Option<Type> {
        to_client(self).map(|item| Type::List(Self::new(item)))
    }
}
