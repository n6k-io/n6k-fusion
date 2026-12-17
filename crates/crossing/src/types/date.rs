use datafusion::arrow::array::{ArrayRef, AsArray};
use datafusion::arrow::datatypes::Date32Type;
use serde_json::{Value as Json, json};

use super::{InPlan, literal, substrait};

pub(super) struct Date;

impl InPlan for Date {
    fn said(&self) -> Json {
        substrait("date", json!({}))
    }

    fn literal(&self, value: &ArrayRef) -> Option<Json> {
        Some(literal("date", value.as_primitive::<Date32Type>().value(0).into()))
    }
}
