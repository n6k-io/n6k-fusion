use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, TimestampMicrosecondArray};
use n6k_fusion_core::types::Type;
use pyo3::prelude::*;

use super::InPython;
use super::moments::{datetimes, moment};
use super::timestamp::DATETIME;
use crate::column::{self, Cell};
use crate::rows::Values;

pub(super) struct TimestampTz;

impl InPython for TimestampTz {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let values = column::each(cells, &Type::TimestampTz, &[&DATETIME], |_, v| moment(v, true))?;
        Ok(Arc::new(TimestampMicrosecondArray::from(values).with_timezone("UTC")))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        datetimes(py, values, true)
    }

    fn numpy_type(&self) -> Option<&'static str> {
        Some("M8[us]")
    }
}
