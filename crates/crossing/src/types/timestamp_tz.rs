use serde_json::{Value as Json, json};

use super::{InPlan, substrait};

pub(super) struct TimestampTz;

impl InPlan for TimestampTz {
    fn said(&self) -> Json {
        substrait("timestampTz", json!({}))
    }

    fn readable(&self) -> Json {
        substrait("precisionTimestampTz", json!({ "precision": 6 }))
    }
}
