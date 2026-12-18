use datafusion::arrow::array::{ArrayRef, AsArray};
use serde_json::{Value as Json, json};

use super::{InPlan, literal, substrait};

pub(super) struct Boolean;

impl InPlan for Boolean {
    fn said(&self) -> Json {
        substrait("bool", json!({}))
    }

    fn literal(&self, value: &ArrayRef) -> Option<Json> {
        Some(literal("boolean", value.as_boolean().value(0).into()))
    }
}
