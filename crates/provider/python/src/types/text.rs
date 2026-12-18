use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, StringArray};
use n6k_fusion_core::types::Type;
use pyo3::prelude::*;
use pyo3::types::PyString;

use super::InPython;
use crate::column::{self, Cell};
use crate::kind::Kind;
use crate::rows::{self, Values};

pub static STR: Kind = Kind {
    name: "str",
    is: |value| Ok(value.is_instance_of::<PyString>()),
    declared: Some((|py| Ok(py.get_type::<PyString>().into_any()), Type::Text)),
    told_by: |_| Ok(Type::Text),
    numpy: None,
};

pub(super) struct Text;

impl InPython for Text {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let values = column::each(cells, &Type::Text, &[&STR], |_, v| v.extract::<String>())?;
        Ok(Arc::new(StringArray::from(values)))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let values = values.as_string::<i32>();
        rows::each(py, values, |at| Ok(PyString::new(py, values.value(at)).into_any()))
    }
}
