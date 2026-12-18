use n6k_fusion_core::types::Type;
use serde_json::Value as Json;

use super::{InPlan, named};

pub(super) struct Geometry;

impl InPlan for Geometry {
    /// Substrait has none.
    fn said(&self) -> Json {
        named(&Type::Geometry.to_string())
    }
}
