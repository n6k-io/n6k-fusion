use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StructArray};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::Field;
use n6k_fusion_core::types::{Fields, Type};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyDict;

use super::{InPython, in_python};
use crate::column::{self, Cell, DECLARE, cell, wrong};
use crate::kind::Kind;
use crate::rows::{self, Values};

pub static DICT: Kind = Kind {
    name: "dict",
    is: |value| Ok(value.is_instance_of::<PyDict>()),
    declared: None,
    told_by: |_| wrong(format!("its dicts do not tell the types of their fields: {DECLARE}")),
    numpy: None,
};

impl InPython for Fields {
    /// A field that a dict lacks is NULL.
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let to = Type::Struct(self.clone());
        let dicts = column::each(cells, &to, &[&DICT], |_, dict| {
            let dict = dict.cast::<PyDict>()?.clone();
            for key in dict.keys() {
                let key: Option<String> = key.extract().ok();
                if !self.iter().any(|(name, _)| Some(name) == key.as_ref()) {
                    return wrong(format!("a dict has a key that is no field of a {to}"));
                }
            }
            Ok(dict)
        })?;
        let columns = self.iter().map(|(name, of)| {
            let values = dicts.iter().map(|dict| match dict {
                Some(dict) => dict.get_item(name)?.map_or(Ok(None), cell),
                None => Ok(None),
            });
            column::of_cells(&values.collect::<PyResult<Vec<_>>>()?, of)
        });
        let columns = columns.collect::<PyResult<Vec<_>>>()?;
        let fields = self.iter().zip(&columns).map(|((name, _), c)| Field::new(name, c.data_type().clone(), true));
        let there = NullBuffer::from_iter(dicts.iter().map(Option::is_some));
        let structs = StructArray::try_new(fields.collect(), columns.clone(), Some(there));
        Ok(Arc::new(structs.map_err(|e| PyValueError::new_err(e.to_string()))?))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let structs = values.as_struct();
        let columns = self.iter().zip(structs.columns()).map(|((_, of), column)| in_python(of).to_python(py, column));
        let columns = columns.collect::<PyResult<Vec<_>>>()?;
        rows::each(py, structs, |at| {
            let dict = PyDict::new(py);
            for ((name, _), column) in self.iter().zip(&columns) {
                dict.set_item(name, &column[at])?;
            }
            Ok(dict.into_any())
        })
    }
}
