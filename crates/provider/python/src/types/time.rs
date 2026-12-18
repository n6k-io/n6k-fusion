use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, Time64MicrosecondArray, Time64NanosecondArray};
use datafusion::arrow::datatypes::{Time64MicrosecondType, TimeUnit};
use n6k_fusion_core::types::Type;
use pyo3::prelude::*;

use super::InPython;
use super::moments::time_of_day;
use crate::column::{self, Cell, DAY_US, counted, does_not_fit, unit_of, wrong};
use crate::kind::{Class, Kind};
use crate::rows::{self, Values};

static CLASS: Class = Class::new("datetime", "time");

pub static TIME: Kind = Kind {
    name: "time",
    is: |value| CLASS.holds(value),
    declared: Some((|py| CLASS.get(py), Type::Time)),
    told_by: |_| Ok(Type::Time),
    numpy: None,
};

pub(super) struct Time;

impl InPython for Time {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let time = |_, v: &Bound<'_, PyAny>| {
            if !v.getattr("tzinfo")?.is_none() {
                return wrong("a value has a timezone, and a TIME has none");
            }
            time_of_day(v)
        };
        Ok(Arc::new(Time64MicrosecondArray::from(column::each(cells, &Type::Time, &[&TIME], time)?)))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let values = values.as_primitive::<Time64MicrosecondType>();
        let time = py.import("datetime")?.getattr("time")?;
        rows::each(py, values, |at| {
            let micros = values.value(at);
            let seconds = micros / 1_000_000;
            time.call1((seconds / 3600, seconds / 60 % 60, seconds % 60, micros % 1_000_000))
        })
    }

    fn takes_numpy(&self, kind: char) -> bool {
        kind == 'm'
    }

    fn of_numpy(&self, array: &Bound<'_, PyAny>, kind: char) -> PyResult<Option<ArrayRef>> {
        if kind == 'm' { times_of_day(array).map(Some) } else { Ok(None) }
    }

    fn numpy_type(&self) -> Option<&'static str> {
        Some("m8[us]")
    }
}

fn times_of_day(array: &Bound<'_, PyAny>) -> PyResult<ArrayRef> {
    let (unit, per_day) = match unit_of(&array.getattr("dtype")?)?.as_str() {
        "h" | "m" | "s" | "ms" | "us" => (TimeUnit::Microsecond, DAY_US),
        "ns" => (TimeUnit::Nanosecond, DAY_US * 1000),
        unit => return wrong(format!("its values are in a unit that no TIME is in: {unit}")),
    };
    let nanos = unit == TimeUnit::Nanosecond;
    let counts = counted(array, if nanos { "m8[ns]" } else { "m8[us]" })?;
    if counts.iter().flatten().any(|count| !(0..per_day).contains(count)) {
        return does_not_fit(&Type::Time);
    }
    Ok(if nanos {
        Arc::new(Time64NanosecondArray::from(counts))
    } else {
        Arc::new(Time64MicrosecondArray::from(counts))
    })
}
