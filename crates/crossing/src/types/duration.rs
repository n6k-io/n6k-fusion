use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::TimeUnit;
use datafusion_substrait::variation_const::DURATION_INTERVAL_DAY_TYPE_VARIATION_REF;
use n6k_fusion_core::types::{Duration, Type, TypeError};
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
