use crate::types::{Type, TypeError};
use arrow::datatypes::TimeUnit;
use serde_json::{Value as Json, json};

use super::{InPlan, body, named, substrait};

impl InPlan for TimeUnit {
    fn said(&self) -> Json {
        match self {
            Self::Microsecond => substrait("timestamp", json!({})),
            Self::Second | Self::Millisecond | Self::Nanosecond => named(&Type::Timestamp(*self).to_string()),
        }
    }
}

/// Deprecated, in microseconds: DataFusion takes it for seconds.
pub(super) fn unread(node: &Json) -> Option<Result<Type, TypeError>> {
    body(node, "timestamp").map(|_| Ok(Type::Timestamp(TimeUnit::Microsecond)))
}
