use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, FixedSizeBinaryArray};
use n6k_fusion_core::types::Type;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyDict;

use super::InPython;
use crate::column::{self, Cell};
use crate::kind::{Class, Kind};
use crate::rows::{self, Values};

static CLASS: Class = Class::new("uuid", "UUID");

pub static UUID: Kind = Kind {
    name: "UUID",
    is: |value| CLASS.holds(value),
    declared: Some((|py| CLASS.get(py), Type::Uuid)),
    told_by: |_| Ok(Type::Uuid),
    numpy: None,
};

pub(super) struct Uuid;

impl InPython for Uuid {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let uuids = column::each(cells, &Type::Uuid, &[&UUID], |_, v| v.getattr("bytes")?.extract::<[u8; 16]>())?;
        let uuids = FixedSizeBinaryArray::try_from_sparse_iter_with_size(uuids.into_iter(), 16);
        Ok(Arc::new(uuids.map_err(|e| PyValueError::new_err(e.to_string()))?))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let uuids = values.as_fixed_size_binary();
        let class = CLASS.get(py)?;
        rows::each(py, uuids, |at| {
            let kwargs = PyDict::new(py);
            kwargs.set_item("bytes", pyo3::types::PyBytes::new(py, uuids.value(at)))?;
            class.call((), Some(&kwargs))
        })
    }
}
