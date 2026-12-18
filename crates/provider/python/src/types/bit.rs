use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, StringArray};
use n6k_fusion_core::types::Type;
use pyo3::prelude::*;
use pyo3::types::PyString;

use super::InPython;
use super::text::STR;
use crate::column::{self, Cell, wrong_value};
use crate::rows::{self, Values};

/// Its text of `0`s and `1`s, as DuckDB's Python client gives it.
pub(super) struct Bit;

impl InPython for Bit {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let texts = column::each(cells, &Type::Bit, &[&STR], |_, v| v.extract::<String>())?;
        let texts: ArrayRef = Arc::new(StringArray::from(texts));
        Type::Bit.fit_from(&Type::Text, &texts).map_err(wrong_value)
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let values = values.as_string::<i32>();
        rows::each(py, values, |at| Ok(PyString::new(py, values.value(at)).into_any()))
    }
}
