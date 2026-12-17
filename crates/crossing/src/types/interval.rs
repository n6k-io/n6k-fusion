use datafusion::arrow::array::{ArrayRef, AsArray};
use datafusion::arrow::datatypes::IntervalMonthDayNanoType;
use n6k_fusion_core::types::{Type, TypeError};
use serde_json::{Value as Json, json};

use super::{InPlan, named, substrait};

pub(super) struct Interval;

impl InPlan for Interval {
    fn said(&self) -> Json {
        named(&Type::Interval.to_string())
    }

    /// A client holds microseconds.
    fn sent(&self, values: &ArrayRef) -> Result<(), TypeError> {
        let intervals = values.as_primitive::<IntervalMonthDayNanoType>();
        let exact = intervals.iter().flatten().all(|of| of.nanoseconds % 1000 == 0);
        if exact { Ok(()) } else { Err(TypeError::DoesNotFit(Type::Interval)) }
    }

    fn readable(&self) -> Json {
        substrait("intervalCompound", json!({}))
    }
}
