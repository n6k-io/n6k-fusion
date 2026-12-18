use n6k_fusion_core::types::Type;
use serde_json::{Value as Json, json};

use super::{InPlan, named, substrait};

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
