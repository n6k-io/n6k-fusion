use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, Int64Array, UInt64Array};
use datafusion::arrow::datatypes::{Int64Type, UInt64Type};
use n6k_fusion_core::types::{Int, Type};
use pyo3::prelude::*;
use pyo3::types::PyInt;

use super::InPython;
use crate::column::{self, Cell, does_not_fit, wrong_value};
use crate::kind::Kind;
use crate::rows::{self, Values};

pub static INT: Kind = Kind {
    name: "int",
    is: |value| Ok(value.is_instance_of::<PyInt>()),
    declared: Some((|py| Ok(py.get_type::<PyInt>().into_any()), Type::Int(Int::I64))),
    told_by: |_| Ok(Type::Int(Int::I64)),
    numpy: None,
};

impl InPython for Int {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let to = Type::Int(*self);
        if matches!(self, Self::I128 | Self::U128) {
            return super::bignum::of_ints(cells, &to);
        }
        if *self == Self::U64 {
            let int = |_, v: &Bound<'_, PyAny>| v.extract::<u64>().or_else(|_| does_not_fit(&to));
            return Ok(Arc::new(UInt64Array::from(column::each(cells, &to, &[&INT], int)?)));
        }
        let int = |_, v: &Bound<'_, PyAny>| v.extract::<i64>().or_else(|_| does_not_fit(&to));
        Ok(Arc::new(Int64Array::from(column::each(cells, &to, &[&INT], int)?)))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        if matches!(self, Self::I128 | Self::U128) {
            return super::bignum::to_ints(py, &Type::Int(*self), values);
        }
        if *self == Self::U64 {
            let values = values.as_primitive::<UInt64Type>();
            return rows::each(py, values, |at| Ok(values.value(at).into_pyobject(py)?.into_any()));
        }
        let values = Type::Int(Self::I64).fit_from(&Type::Int(*self), values).map_err(wrong_value)?;
        let values = values.as_primitive::<Int64Type>();
        rows::each(py, values, |at| Ok(values.value(at).into_pyobject(py)?.into_any()))
    }

    fn takes_numpy(&self, kind: char) -> bool {
        matches!(kind, 'i' | 'u')
    }

    fn numpy_type(&self) -> Option<&'static str> {
        Some(match self {
            Self::I128 | Self::U128 => return None,
            Self::I8 => "i1",
            Self::I16 => "i2",
            Self::I32 => "i4",
            Self::I64 => "i8",
            Self::U8 => "u1",
            Self::U16 => "u2",
            Self::U32 => "u4",
            Self::U64 => "u8",
        })
    }
}
