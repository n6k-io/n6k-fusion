use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, BooleanArray};
use n6k_fusion_core::types::Type;
use pyo3::prelude::*;

use super::InPython;
use crate::column::{self, Cell, Kind};
use crate::rows::{self, Values};

pub(super) struct Boolean;

impl InPython for Boolean {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let values = column::each(cells, &Type::Boolean, &[Kind::Bool], |_, v| v.extract::<bool>())?;
        Ok(Arc::new(BooleanArray::from(values)))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let values = values.as_boolean();
        rows::each(py, values, |at| Ok(values.value(at).into_pyobject(py)?.to_owned().into_any()))
    }

    fn takes_numpy(&self, kind: char) -> bool {
        kind == 'b'
    }

    fn to_numpy<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Option<Bound<'py, PyAny>>> {
        rows::flags(py, values.as_boolean()).map(Some)
    }
}
