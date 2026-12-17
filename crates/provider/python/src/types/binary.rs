use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, BinaryArray};
use n6k_fusion_core::types::Type;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::{PyByteArray, PyBytes};

use super::InPython;
use crate::column::{self, Cell};
use crate::kind::Kind;
use crate::rows::{self, Values};

pub static BYTES: Kind = Kind {
    name: "bytes",
    is: |value| Ok(value.is_instance_of::<PyBytes>() || value.is_instance_of::<PyByteArray>()),
    declared: Some((|py| Ok(py.get_type::<PyBytes>().into_any()), Type::Binary)),
    told_by: |_| Ok(Type::Binary),
    numpy: None,
};

pub(super) struct Binary;

impl InPython for Binary {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let bytes = column::each(cells, &Type::Binary, &[&BYTES], |_, v| Ok(v.extract::<PyBackedBytes>()?))?;
        Ok(Arc::new(bytes.iter().map(Option::as_deref).collect::<BinaryArray>()))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let values = values.as_binary::<i32>();
        rows::each(py, values, |at| Ok(PyBytes::new(py, values.value(at)).into_any()))
    }
}
