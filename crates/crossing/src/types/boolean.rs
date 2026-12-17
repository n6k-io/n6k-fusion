use serde_json::{Value as Json, json};

use super::{InPlan, substrait};

pub(super) struct Boolean;

impl InPlan for Boolean {
    fn said(&self) -> Json {
        substrait("bool", json!({}))
    }
}
