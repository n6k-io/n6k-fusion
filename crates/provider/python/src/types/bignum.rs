use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, StringArray};
use n6k_fusion_core::types::Type;
use pyo3::prelude::*;
use pyo3::types::PyInt;

use super::InPython;
use super::int::INT;
use crate::column::{self, Cell, wrong_value};
use crate::rows::{self, Values};

pub(super) struct BigNum;

impl InPython for BigNum {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        of_ints(cells, &Type::BigNum)
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        to_ints(py, &Type::BigNum, values)
    }
}

/// Python's ints, of any size, by their digits.
pub(super) fn of_ints(cells: &[Cell<'_>], to: &Type) -> PyResult<ArrayRef> {
    let digits = column::each(cells, to, &[&INT], |_, v| Ok(v.str()?.to_string()))?;
    let digits: ArrayRef = Arc::new(StringArray::from(digits));
    to.fit_from(&Type::Text, &digits).map_err(wrong_value)
}

pub(super) fn to_ints<'py>(py: Python<'py>, of: &Type, values: &ArrayRef) -> PyResult<Values<'py>> {
    let digits = Type::Text.fit_from(of, values).map_err(wrong_value)?;
    let digits = digits.as_string::<i32>();
    let int = py.get_type::<PyInt>();
    rows::each(py, digits, |at| int.call1((digits.value(at),)))
}
