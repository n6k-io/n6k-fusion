use crate::types::Type;
use serde_json::Value as Json;

use super::{InPlan, named};

pub(super) struct BigNum;

impl InPlan for BigNum {
    /// Substrait has none.
    fn said(&self) -> Json {
        named(&Type::BigNum.to_string())
    }
}
