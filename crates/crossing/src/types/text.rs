use datafusion::arrow::array::{ArrayRef, AsArray};
use serde_json::{Value as Json, json};

use super::{InPlan, literal, substrait};

pub(super) struct Text;

impl InPlan for Text {
    fn said(&self) -> Json {
        substrait("string", json!({}))
    }

    fn literal(&self, value: &ArrayRef) -> Option<Json> {
        Some(literal("string", value.as_string::<i32>().value(0).into()))
    }
}
