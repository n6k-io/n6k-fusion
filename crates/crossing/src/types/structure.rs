use n6k_fusion_core::types::{Fields, Type};
use serde_json::Value as Json;

use super::{InPlan, named};

impl InPlan for Fields {
    /// Substrait's own has no names for its fields.
    fn said(&self) -> Json {
        named(&Type::Struct(self.clone()).to_string())
    }
}
