use crate::types::{Type, TypeError};
use arrow::array::{ArrayRef, AsArray};
use arrow::datatypes::IntervalMonthDayNanoType;
use serde_json::Value as Json;

use super::{InPlan, named};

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
}
