use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use n6k_fusion_core::types::{Members, Type};
use pyo3::prelude::*;

use super::{InPython, in_python};
use crate::column::{Cell, wrong};
use crate::rows::Values;

/// The value of its member in each row, as DuckDB's Python client gives it.
impl InPython for Members {
    fn of_cells(&self, _cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        wrong(format!(
            "a {} is not made of Python values: no value tells which member it is",
            Type::Union(self.clone())
        ))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let unions = values.as_union();
        let members = self.0.iter().zip(0..).map(|((_, of), id)| in_python(of).to_python(py, unions.child(id)));
        let members = members.collect::<PyResult<Vec<_>>>()?;
        let ids = unions.type_ids();
        Ok((0..unions.len()).map(|at| members[ids[at] as usize][at].clone()).collect())
    }
}
