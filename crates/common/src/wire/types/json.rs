use crate::types::Type;
use serde_json::Value as Json;

use super::{InPlan, named};

pub(super) struct JsonText;

impl InPlan for JsonText {
    /// Substrait has none.
    fn said(&self) -> Json {
        named(&Type::Json.to_string())
    }

    /// Without DuckDB's json extension.
    fn to_client(&self) -> Option<Type> {
        Some(Type::Text)
    }
}
