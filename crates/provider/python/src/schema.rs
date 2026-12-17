//! What a host declares the columns of its rows to be.

use arrow::ffi::FFI_ArrowSchema;
use datafusion::arrow::datatypes::{Schema, TimeUnit};
use n6k_fusion_core::types::{Column, ColumnError, Columns, Decimal, Float, Int, Type};
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyCapsule, PyDict, PyFloat, PyInt, PyList, PyString};

use crate::convert::columns_of_rows;

/// A schema, as it is served.
#[pyclass(name = "Schema", frozen)]
pub struct PySchema {
    pub columns: Columns,
}

#[pymethods]
impl PySchema {
    /// Of `{column: type}`, or anything with `__arrow_c_schema__`.
    #[new]
    fn new(declared: &Bound<'_, PyAny>) -> PyResult<Self> {
        let columns = if let Ok(columns) = declared.cast::<PyDict>() {
            of_dict(columns)?
        } else if declared.hasattr("__arrow_c_schema__")? {
            let supported = Columns::try_from(&of_arrow(declared)?);
            supported.map_err(|ColumnError { column, error }| PyValueError::new_err(format!("{column}: {error}")))?
        } else {
            let given = declared.get_type();
            return Err(PyTypeError::new_err(format!(
                "a schema is a dict of column types, or an Arrow schema, not {}",
                given.name()?
            )));
        };
        Ok(Self { columns })
    }

    /// That `rows` are of. What is read of a stream is only its schema.
    #[staticmethod]
    fn of_rows(what: &str, rows: &Bound<'_, PyAny>) -> PyResult<Self> {
        Ok(Self { columns: columns_of_rows(what, rows)? })
    }

    #[getter]
    fn names(&self) -> Vec<String> {
        self.columns.iter().map(|c| c.name.clone()).collect()
    }
}

fn of_arrow(declared: &Bound<'_, PyAny>) -> PyResult<Schema> {
    let capsule = declared.call_method0("__arrow_c_schema__")?;
    let capsule = capsule.cast::<PyCapsule>()?;
    let schema = capsule.pointer_checked(Some(c"arrow_schema"))?.as_ptr() as *const FFI_ArrowSchema;
    // SAFETY: the capsule holds a live ArrowSchema, and outlives this borrow of it.
    Schema::try_from(unsafe { &*schema }).map_err(|e| PyValueError::new_err(e.to_string()))
}

fn of_dict(columns: &Bound<'_, PyDict>) -> PyResult<Columns> {
    if columns.is_empty() {
        return Err(PyValueError::new_err("a schema with no columns"));
    }
    let columns = columns.iter().map(|(name, declared)| {
        let name = column_name(&name)?;
        let data_type = of_type(&declared)?;
        let data_type = data_type.ok_or_else(|| {
            let shown = declared.repr().map(|r| r.to_string()).unwrap_or_default();
            PyValueError::new_err(format!(
                "{name}: {shown} is not a type: expected bool, int, float, str, bytes, date, time, datetime, Decimal, \
                 a list of one, or the name of a SQL type"
            ))
        })?;
        Ok(Column { name, data_type, nullable: true })
    });
    Ok(Columns::new(columns.collect::<PyResult<_>>()?))
}

pub fn column_name(name: &Bound<'_, PyAny>) -> PyResult<String> {
    name.extract().map_err(|_| PyTypeError::new_err("the name of a column is a str"))
}

fn of_type(declared: &Bound<'_, PyAny>) -> PyResult<Option<Type>> {
    let py = declared.py();
    if let Ok(name) = declared.cast::<PyString>() {
        return Ok(name.to_cow()?.parse().ok());
    }
    let datetime = py.import("datetime")?;
    for (python, data_type) in [
        (py.get_type::<PyBool>().into_any(), Type::Boolean),
        (py.get_type::<PyInt>().into_any(), Type::Int(Int::I64)),
        (py.get_type::<PyFloat>().into_any(), Type::Float(Float::F64)),
        (py.get_type::<PyString>().into_any(), Type::Text),
        (py.get_type::<PyBytes>().into_any(), Type::Binary),
        (datetime.getattr("date")?, Type::Date),
        (datetime.getattr("time")?, Type::Time),
        (datetime.getattr("datetime")?, Type::Timestamp(TimeUnit::Microsecond)),
        (py.import("decimal")?.getattr("Decimal")?, Type::Decimal(Decimal::DEFAULT)),
    ] {
        if declared.is(&python) {
            return Ok(Some(data_type));
        }
    }
    let origin = declared.getattr_opt("__origin__")?;
    if !origin.is_some_and(|origin| origin.is(py.get_type::<PyList>())) {
        return Ok(None);
    }
    let (item,): (Bound<'_, PyAny>,) = declared.getattr("__args__")?.extract()?;
    Ok(of_type(&item)?.map(|item| Type::List(Box::new(item))))
}
