use datafusion::arrow::array::ArrayRef;
use n6k_fusion_core::types::Type;
use pyo3::prelude::*;

use super::InPython;
use super::date::Date;
use crate::column::{Cell, wrong_value};
use crate::rows::Values;

/// A `datetime.date`, as a `DATE` is.
pub(super) struct Date64;

impl InPython for Date64 {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        Type::Date64.fit_from(&Type::Date, &Date.of_cells(cells)?).map_err(wrong_value)
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        Date.to_python(py, &Type::Date.fit_from(&Type::Date64, values).map_err(wrong_value)?)
    }
}
