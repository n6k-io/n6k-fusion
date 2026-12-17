use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, StringArray};
use n6k_fusion_core::types::Type;
use pyo3::prelude::*;
use pyo3::types::PyString;

use super::InPython;
use crate::column::{self, Cell, Kind};
use crate::rows::{self, Values};

pub(super) struct Text;

impl InPython for Text {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let values = column::each(cells, &Type::Text, &[Kind::Str], |_, v| v.extract::<String>())?;
        Ok(Arc::new(StringArray::from(values)))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let values = values.as_string::<i32>();
        rows::each(py, values, |at| Ok(PyString::new(py, values.value(at)).into_any()))
    }
}
