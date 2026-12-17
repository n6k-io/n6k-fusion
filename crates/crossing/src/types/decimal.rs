use n6k_fusion_core::types::Decimal;
use serde_json::{Value as Json, json};

use super::{InPlan, substrait};

impl InPlan for Decimal {
    fn said(&self) -> Json {
        substrait("decimal", json!({ "precision": self.precision(), "scale": self.scale() }))
    }
}
