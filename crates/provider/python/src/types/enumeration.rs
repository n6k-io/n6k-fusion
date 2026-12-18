use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, StringArray};
use n6k_fusion_core::types::{Labels, Type};
use pyo3::prelude::*;
use pyo3::types::PyString;

use super::InPython;
use super::text::STR;
use crate::column::{self, Cell, wrong_value};
use crate::rows::{self, Values};

/// Its labels, as DuckDB's Python client gives them.
impl InPython for Labels {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let of = Type::Enum(self.clone());
        let texts = column::each(cells, &of, &[&STR], |_, v| v.extract::<String>())?;
        let texts: ArrayRef = Arc::new(StringArray::from(texts));
        of.fit_from(&Type::Text, &texts).map_err(wrong_value)
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let texts = Type::Text.fit_from(&Type::Enum(self.clone()), values).map_err(wrong_value)?;
        let texts = texts.as_string::<i32>().clone();
        rows::each(py, &texts, |at| Ok(PyString::new(py, texts.value(at)).into_any()))
    }
}
