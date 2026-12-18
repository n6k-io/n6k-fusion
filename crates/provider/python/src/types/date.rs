use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, Date32Array};
use datafusion::arrow::buffer::Buffer;
use datafusion::arrow::datatypes::Date32Type;
use n6k_fusion_core::types::Type;
use pyo3::prelude::*;

use super::InPython;
use super::moments::{EPOCH, days};
use crate::column::{self, Cell};
use crate::kind::{Class, Kind};
use crate::rows::{self, Values};

static CLASS: Class = Class::new("datetime", "date");

pub static DATE: Kind = Kind {
    name: "date",
    is: |value| CLASS.holds(value),
    declared: Some((|py| CLASS.get(py), Type::Date)),
    told_by: |_| Ok(Type::Date),
    numpy: None,
};

pub(super) struct Date;

impl InPython for Date {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let values = column::each(cells, &Type::Date, &[&DATE], |_, v| Ok(days(v)? as i32))?;
        Ok(Arc::new(Date32Array::from(values)))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let values = values.as_primitive::<Date32Type>();
        let date = py.import("datetime")?.getattr("date")?;
        rows::each(py, values, |at| date.call_method1("fromordinal", (i64::from(values.value(at)) + EPOCH,)))
    }

    fn takes_numpy(&self, kind: char) -> bool {
        kind == 'M'
    }

    /// numpy counts days in 64 bits.
    fn to_numpy<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Option<Bound<'py, PyAny>>> {
        let days = values.as_primitive::<Date32Type>().values().iter().map(|day| i64::from(*day));
        rows::in_place(py, Buffer::from_vec(days.collect::<Vec<_>>()), "M8[D]").map(Some)
    }
}
