use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, NullArray};
use n6k_fusion_core::types::Type;
use pyo3::prelude::*;

use super::InPython;
use crate::column::{self, Cell};
use crate::rows::Values;

pub(super) struct Null;

impl InPython for Null {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        column::each(cells, &Type::Null, &[], |_, _| Ok(()))?;
        Ok(Arc::new(NullArray::new(cells.len())))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        Ok(vec![py.None().into_bound(py); values.len()])
    }
}
