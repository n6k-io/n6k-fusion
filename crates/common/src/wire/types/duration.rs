use crate::types::{Duration, Type, TypeError};
use arrow::array::ArrayRef;
use arrow::datatypes::TimeUnit;
use serde_json::Value as Json;

use super::{InPlan, named};

impl InPlan for Duration {
    fn said(&self) -> Json {
        named(&Type::Duration(*self).to_string())
    }

    /// A client holds microseconds.
    fn sent(&self, values: &ArrayRef) -> Result<(), TypeError> {
        match self.0 {
            TimeUnit::Nanosecond => Type::Duration(Duration(TimeUnit::Microsecond)).fit(values).map(drop),
            TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Microsecond => Ok(()),
        }
        .map_err(|_| TypeError::DoesNotFit(Type::Interval))
    }

    fn to_client(&self) -> Option<Type> {
        Some(Type::Interval)
    }
}
