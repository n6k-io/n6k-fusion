use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, Time64MicrosecondArray};
use datafusion::arrow::datatypes::Time64MicrosecondType;
use n6k_fusion_core::types::Type;
use pyo3::prelude::*;

use super::InPython;
use super::moments::time_of_day;
use crate::column::{self, Cell, Kind, wrong};
use crate::rows::{self, Values};

pub(super) struct Time;

impl InPython for Time {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let time = |_, v: &Bound<'_, PyAny>| {
            if !v.getattr("tzinfo")?.is_none() {
                return wrong("a value has a timezone, and a TIME has none");
            }
            time_of_day(v)
        };
        Ok(Arc::new(Time64MicrosecondArray::from(column::each(cells, &Type::Time, &[Kind::Time], time)?)))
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

    fn numpy_type(&self) -> Option<&'static str> {
        Some("m8[us]")
    }
}
