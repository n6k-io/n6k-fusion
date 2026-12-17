use datafusion::arrow::datatypes::TimeUnit;
use datafusion_substrait::variation_const::DURATION_INTERVAL_DAY_TYPE_VARIATION_REF;
use n6k_fusion_core::types::{Duration, Type};
use serde_json::{Value as Json, json};

use super::{InPlan, named, substrait};

impl InPlan for Duration {
    fn said(&self) -> Json {
        named(&Type::Duration(*self).to_string())
    }

    fn readable(&self) -> Json {
        let precision = match self.0 {
            TimeUnit::Second => 0,
            TimeUnit::Millisecond => 3,
            TimeUnit::Microsecond => 6,
            TimeUnit::Nanosecond => 9,
        };
        let variation = DURATION_INTERVAL_DAY_TYPE_VARIATION_REF;
        substrait("intervalDay", json!({ "precision": precision, "typeVariationReference": variation }))
    }

    fn to_client(&self) -> Option<Type> {
        Some(Type::Interval)
    }
}
