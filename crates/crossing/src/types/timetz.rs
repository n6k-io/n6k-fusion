use n6k_fusion_core::types::Type;
use serde_json::Value as Json;

use super::{InPlan, named};

pub(super) struct TimeTz;

impl InPlan for TimeTz {
    /// Substrait has none.
    fn said(&self) -> Json {
        named(&Type::TimeTz.to_string())
    }
}
