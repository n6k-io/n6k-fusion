use crate::types::Type;
use serde_json::Value as Json;

use super::{InPlan, named};

pub(super) struct Null;

impl InPlan for Null {
    fn said(&self) -> Json {
        named(&Type::Null.to_string())
    }
}
