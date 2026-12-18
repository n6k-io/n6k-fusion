use n6k_fusion_core::types::Type;
use serde_json::Value as Json;

use super::{InPlan, named};

pub(super) struct JsonText;

impl InPlan for JsonText {
    /// Substrait has none.
    fn said(&self) -> Json {
        named(&Type::Json.to_string())
    }
}

/// `compat_json_compare`: how a comparison of JSON reads it. Only by its text, DuckDB's reading, is done.
pub(super) fn honours(option: &str, preference: &[String]) -> Option<bool> {
    (option == "compat_json_compare").then(|| matches!(preference, [only] if only == "text"))
}
