use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, BinaryArray};
use n6k_fusion_core::types::Type;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use super::InPython;
use super::binary::BYTES;
use crate::column::{self, Cell};
use crate::rows::{self, Values};

/// Its well-known binary.
pub(super) struct Geometry;

impl InPython for Geometry {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let shapes = column::each(cells, &Type::Geometry, &[&BYTES], |_, v| v.extract::<Vec<u8>>())?;
        Ok(Arc::new(shapes.iter().map(Option::as_deref).collect::<BinaryArray>()))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let values = values.as_binary::<i32>();
        rows::each(py, values, |at| Ok(PyBytes::new(py, values.value(at)).into_any()))
    }
}
