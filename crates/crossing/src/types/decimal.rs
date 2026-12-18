use n6k_fusion_core::types::{Decimal, Type};
use serde_json::{Value as Json, json};

use super::{InPlan, named, substrait};

impl InPlan for Decimal {
    fn said(&self) -> Json {
        if self.precision() > Self::DUCKDB {
            return named(&Type::Decimal(*self).to_string());
        }
        substrait("decimal", json!({ "precision": self.precision(), "scale": self.scale() }))
    }

    /// A client has none of more digits: its text says each.
    fn to_client(&self) -> Option<Type> {
        (self.precision() > Self::DUCKDB).then_some(Type::Text)
    }

    fn on_wire(&self) -> Option<Type> {
        self.to_client()
    }
}
