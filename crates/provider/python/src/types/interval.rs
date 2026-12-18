use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, IntervalMonthDayNanoArray};
use datafusion::arrow::datatypes::{IntervalMonthDayNano, IntervalMonthDayNanoType};
use n6k_fusion_core::types::Type;
use pyo3::prelude::*;

use super::InPython;
use super::duration::{TIMEDELTA, length, lengths};
use super::list::LIST;
use crate::column::{self, Cell, does_not_fit, wrong};
use crate::rows::{self, Values};

pub(super) struct Interval;

/// `(months, days, nanoseconds)`, as pyarrow has it: a timedelta has no months.
impl InPython for Interval {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let values = column::each(cells, &Type::Interval, &[&TIMEDELTA, &LIST], |kind, v| {
            if *kind == TIMEDELTA {
                let nanos = length(v)?.and_then(|micros| micros.checked_mul(1000));
                return nanos
                    .map_or_else(|| does_not_fit(&Type::Interval), |nanos| Ok(IntervalMonthDayNano::new(0, 0, nanos)));
            }
            match v.extract::<(i32, i32, i64)>() {
                Ok((months, days, nanos)) => Ok(IntervalMonthDayNano::new(months, days, nanos)),
                Err(_) => wrong("an INTERVAL is a timedelta or (months, days, nanoseconds)"),
            }
        })?;
        Ok(Arc::new(IntervalMonthDayNanoArray::from(values)))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let values = values.as_primitive::<IntervalMonthDayNanoType>();
        rows::each(py, values, |at| {
            let of = values.value(at);
            Ok((of.months, of.days, of.nanoseconds).into_pyobject(py)?.into_any())
        })
    }

    fn takes_numpy(&self, kind: char) -> bool {
        kind == 'm'
    }

    fn of_numpy(&self, array: &Bound<'_, PyAny>, kind: char) -> PyResult<Option<ArrayRef>> {
        if kind == 'm' { lengths(array).map(Some) } else { Ok(None) }
    }
}
