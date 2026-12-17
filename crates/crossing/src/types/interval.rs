use n6k_fusion_core::types::Type;
use serde_json::{Value as Json, json};

use super::{InPlan, named, substrait};

pub(super) struct Interval;

impl InPlan for Interval {
    fn said(&self) -> Json {
        named(&Type::Interval.to_string())
    }

    fn readable(&self) -> Json {
        substrait("intervalCompound", json!({}))
    }
}
