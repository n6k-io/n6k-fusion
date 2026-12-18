use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, AsArray, DurationMicrosecondArray, DurationMillisecondArray, DurationNanosecondArray, DurationSecondArray,
};
use datafusion::arrow::datatypes::{DurationMicrosecondType, TimeUnit};
use n6k_fusion_core::types::{Duration, Type};
use pyo3::prelude::*;

use super::InPython;
use crate::column::{self, Cell, counted, does_not_fit, unit_of, wrong, wrong_value};
use crate::kind::{Class, Kind};
use crate::rows::{self, Values};

static CLASS: Class = Class::new("datetime", "timedelta");

const MICROS: Type = Type::Duration(Duration(TimeUnit::Microsecond));

pub static TIMEDELTA: Kind = Kind {
    name: "timedelta",
    is: |value| CLASS.holds(value),
    declared: Some((|py| CLASS.get(py), MICROS)),
    told_by: |_| Ok(MICROS),
    numpy: Some('m'),
};

/// In microseconds; `None` if there are too many.
pub(super) fn length(of: &Bound<'_, PyAny>) -> PyResult<Option<i64>> {
    let part = |name| of.getattr(name)?.extract::<i64>();
    let (seconds, micros) = (part("days")? * 86_400 + part("seconds")?, part("microseconds")?);
    Ok(seconds.checked_mul(1_000_000).and_then(|of| of.checked_add(micros)))
}

pub(super) fn lengths(array: &Bound<'_, PyAny>) -> PyResult<ArrayRef> {
    Ok(match unit_of(&array.getattr("dtype")?)?.as_str() {
        "W" | "D" | "h" | "m" | "s" => Arc::new(DurationSecondArray::from(counted(array, "m8[s]")?)),
        "ms" => Arc::new(DurationMillisecondArray::from(counted(array, "m8[ms]")?)),
        "us" => Arc::new(DurationMicrosecondArray::from(counted(array, "m8[us]")?)),
        "ns" => Arc::new(DurationNanosecondArray::from(counted(array, "m8[ns]")?)),
        unit => return wrong(format!("its values are in a unit that no column holds: {unit}")),
    })
}

impl InPython for Duration {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let to = Type::Duration(*self);
        let values = column::each(cells, &to, &[&TIMEDELTA], |_, v| length(v)?.map_or_else(|| does_not_fit(&to), Ok))?;
        Ok(Arc::new(DurationMicrosecondArray::from(values)))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let values = MICROS.fit_from(&Type::Duration(*self), values).map_err(wrong_value)?;
        let values = values.as_primitive::<DurationMicrosecondType>();
        let delta = py.import("datetime")?.getattr("timedelta")?;
        rows::each(py, values, |at| delta.call1((0, 0, values.value(at))))
    }

    fn takes_numpy(&self, kind: char) -> bool {
        kind == 'm'
    }

    fn of_numpy(&self, array: &Bound<'_, PyAny>, kind: char) -> PyResult<Option<ArrayRef>> {
        if kind == 'm' { lengths(array).map(Some) } else { Ok(None) }
    }

    fn numpy_type(&self) -> Option<&'static str> {
        Some(match self.0 {
            TimeUnit::Second => "m8[s]",
            TimeUnit::Millisecond => "m8[ms]",
            TimeUnit::Microsecond => "m8[us]",
            TimeUnit::Nanosecond => "m8[ns]",
        })
    }
}
