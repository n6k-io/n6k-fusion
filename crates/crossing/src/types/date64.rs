use n6k_fusion_core::types::Type;
use serde_json::Value as Json;

use super::{InPlan, named};

pub(super) struct Date64;

impl InPlan for Date64 {
    /// Substrait has none.
    fn said(&self) -> Json {
        named(&Type::Date64.to_string())
    }

    /// A client has a `DATE` of days.
    fn to_client(&self) -> Option<Type> {
        Some(Type::Date)
    }

    fn on_wire(&self) -> Option<Type> {
        Some(Type::Date)
    }
}
