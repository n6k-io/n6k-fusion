use serde_json::{Value as Json, json};

use super::{InPlan, substrait};

pub(super) struct Text;

impl InPlan for Text {
    fn said(&self) -> Json {
        substrait("string", json!({}))
    }
}
