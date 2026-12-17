use serde_json::{Value as Json, json};

use super::{InPlan, substrait};

pub(super) struct Time;

impl InPlan for Time {
    fn said(&self) -> Json {
        substrait("time", json!({}))
    }

    fn readable(&self) -> Json {
        substrait("precisionTime", json!({ "precision": 6, "typeVariationReference": 1 }))
    }
}
