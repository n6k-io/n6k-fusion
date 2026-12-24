//! What a Python value is, before there is a `Type` to ask.

use n6k_fusion_common::types::Type;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::PyType;

use crate::column::Cell;

/// Values of one Python class. `types::KINDS` is the only list of those there are.
pub struct Kind {
    pub name: &'static str,
    pub is: fn(&Bound<'_, PyAny>) -> PyResult<bool>,
    /// The class a host declares a column by, and what it then is.
    pub declared: Option<(GetClass, Type)>,
    /// What a column is whose values are all these, where no one declares it.
    pub told_by: fn(&[Cell<'_>]) -> PyResult<Type>,
    /// The `dtype.kind` of the numpy arrays that are also these, where numpy's own number or moment is not.
    pub numpy: Option<char>,
}

type GetClass = for<'py> fn(Python<'py>) -> PyResult<Bound<'py, PyAny>>;

impl PartialEq for Kind {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

/// One that is imported where it is first needed.
pub struct Class {
    module: &'static str,
    name: &'static str,
    found: PyOnceLock<Py<PyType>>,
}

impl Class {
    pub const fn new(module: &'static str, name: &'static str) -> Self {
        Self { module, name, found: PyOnceLock::new() }
    }

    pub fn get<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        Ok(self.found.import(py, self.module, self.name)?.clone().into_any())
    }

    pub fn holds(&self, value: &Bound<'_, PyAny>) -> PyResult<bool> {
        value.is_instance(self.found.import(value.py(), self.module, self.name)?)
    }
}
