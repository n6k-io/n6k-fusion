use n6k_fusion_core::types::Type;
use serde_json::Value as Json;

use super::{InPlan, named};

pub(super) struct Bit;

impl InPlan for Bit {
    /// Substrait has none.
    fn said(&self) -> Json {
        named(&Type::Bit.to_string())
    }
}
