use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListArray};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::datatypes::Field;
use n6k_fusion_core::types::Type;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyList, PyTuple};

use super::{InPython, in_python};
use crate::column::{self, Cell, told_by};
use crate::kind::Kind;
use crate::rows::{self, Values};

pub static LIST: Kind = Kind {
    name: "list",
    is: |value| Ok(value.is_instance_of::<PyList>() || value.is_instance_of::<PyTuple>()),
    declared: None,
    told_by: |cells| Ok(Type::List(Box::new(told_by(&items_of(cells)?.1)?))),
    numpy: None,
};

/// How many items each list has, and all of them.
fn items_of<'py>(cells: &[Cell<'py>]) -> PyResult<(Vec<usize>, Vec<Cell<'py>>)> {
    let mut lengths = Vec::with_capacity(cells.len());
    let mut items = Vec::new();
    for cell in cells {
        let before = items.len();
        if let Some((_, list)) = cell {
            items.extend(column::cells(list.try_iter()?)?);
        }
        lengths.push(items.len() - before);
    }
    Ok((lengths, items))
}

/// Its items'.
impl InPython for Box<Type> {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        column::each(cells, &Type::List(self.clone()), &[&LIST], |_, _| Ok(()))?;
        let (lengths, items) = items_of(cells)?;
        let items = column::of_cells(&items, self)?;
        let there = NullBuffer::from_iter(cells.iter().map(Option::is_some));
        let item = Arc::new(Field::new("item", items.data_type().clone(), true));
        let lists = ListArray::try_new(item, OffsetBuffer::from_lengths(lengths), items, Some(there));
        Ok(Arc::new(lists.map_err(|e| PyValueError::new_err(e.to_string()))?))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let lists = values.as_list::<i32>();
        rows::each(py, lists, |at| Ok(PyList::new(py, in_python(self).to_python(py, &lists.value(at))?)?.into_any()))
    }
}
