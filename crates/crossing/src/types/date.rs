use serde_json::{Value as Json, json};

use super::{InPlan, substrait};

pub(super) struct Date;

impl InPlan for Date {
    fn said(&self) -> Json {
        substrait("date", json!({}))
    }
}
