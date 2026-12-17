use datafusion::arrow::datatypes::TimeUnit;
use n6k_fusion_core::types::Type;
use serde_json::{Value as Json, json};

use super::{InPlan, named, substrait};

impl InPlan for TimeUnit {
    fn said(&self) -> Json {
        match self {
            Self::Microsecond => substrait("timestamp", json!({})),
            Self::Second | Self::Millisecond | Self::Nanosecond => named(&Type::Timestamp(*self).to_string()),
        }
    }

    fn readable(&self) -> Json {
        let precision = match self {
            Self::Second => 0,
            Self::Millisecond => 3,
            Self::Microsecond => 6,
            Self::Nanosecond => 9,
        };
        substrait("precisionTimestamp", json!({ "precision": precision }))
    }
}
