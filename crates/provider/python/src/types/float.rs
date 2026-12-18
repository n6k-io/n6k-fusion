use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, Float64Array};
use datafusion::arrow::datatypes::Float64Type;
use n6k_fusion_core::types::{Float, Type};
use pyo3::prelude::*;
use pyo3::types::PyFloat;

use super::InPython;
use super::int::INT;
use crate::column::{self, Cell, does_not_fit, wrong_value};
use crate::kind::Kind;
use crate::rows::{self, Values};

pub static FLOAT: Kind = Kind {
    name: "float",
    is: |value| Ok(value.is_instance_of::<PyFloat>()),
    declared: Some((|py| Ok(py.get_type::<PyFloat>().into_any()), Type::Float(Float::F64))),
    told_by: |_| Ok(Type::Float(Float::F64)),
    numpy: None,
};

impl InPython for Float {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let to = Type::Float(*self);
        let float = |kind: &Kind, v: &Bound<'_, PyAny>| match v.extract::<f64>() {
            Ok(float) if *kind != INT || v.eq(float)? => Ok(float),
            _ => does_not_fit(&to),
        };
        let floats: ArrayRef = Arc::new(Float64Array::from(column::each(cells, &to, &[&FLOAT, &INT], float)?));
        to.fit_from(&Type::Float(Self::F64), &floats).map_err(wrong_value)
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let values = Type::Float(Self::F64).fit_from(&Type::Float(*self), values).map_err(wrong_value)?;
        let values = values.as_primitive::<Float64Type>();
        rows::each(py, values, |at| Ok(values.value(at).into_pyobject(py)?.into_any()))
    }

    fn takes_numpy(&self, kind: char) -> bool {
        matches!(kind, 'i' | 'u' | 'f')
    }

    fn numpy_type(&self) -> Option<&'static str> {
        match self {
            Self::F16 => Some("f2"),
            Self::F32 => Some("f4"),
            Self::F64 => Some("f8"),
        }
    }
}
