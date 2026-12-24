use serde_json::{Value as Json, json};

use super::{InPlan, substrait};

pub(super) struct Binary;

impl InPlan for Binary {
    fn said(&self) -> Json {
        substrait("binary", json!({}))
    }
}
