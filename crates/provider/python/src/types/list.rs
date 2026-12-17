use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListArray};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::datatypes::Field;
use n6k_fusion_core::types::Type;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyList;

use super::{InPython, in_python};
use crate::column::{self, Cell, Kind, items_of};
use crate::rows::{self, Values};

/// Its items'.
impl InPython for Box<Type> {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        column::each(cells, &Type::List(self.clone()), &[Kind::List], |_, _| Ok(()))?;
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
