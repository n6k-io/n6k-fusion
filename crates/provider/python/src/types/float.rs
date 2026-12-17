use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, Float64Array};
use datafusion::arrow::datatypes::Float64Type;
use n6k_fusion_core::types::{Float, Type};
use pyo3::prelude::*;

use super::InPython;
use crate::column::{self, Cell, Kind, does_not_fit, fitted};
use crate::rows::{self, Values};

impl InPython for Float {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let to = Type::Float(*self);
        let float = |kind, v: &Bound<'_, PyAny>| match v.extract::<f64>() {
            Ok(float) if kind != Kind::Int || v.eq(float)? => Ok(float),
            _ => does_not_fit(&to),
        };
        Ok(Arc::new(Float64Array::from(column::each(cells, &to, &[Kind::Float, Kind::Int], float)?)))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let values = fitted(values, &Type::Float(Self::F64))?;
        let values = values.as_primitive::<Float64Type>();
        rows::each(py, values, |at| Ok(values.value(at).into_pyobject(py)?.into_any()))
    }

    fn takes_numpy(&self, kind: char) -> bool {
        matches!(kind, 'i' | 'u' | 'f')
    }

    fn numpy_type(&self) -> Option<&'static str> {
        match self {
            Self::F32 => Some("f4"),
            Self::F64 => Some("f8"),
        }
    }
}
