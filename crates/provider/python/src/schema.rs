//! What a host declares the columns of its rows to be.

use std::sync::Arc;

use arrow::ffi::FFI_ArrowSchema;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use n6k_fusion_core::database::schema_ipc;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyCapsule, PyDict, PyFloat, PyInt, PyList, PyString};

use crate::convert::{schema_of_rows, served_schema};

/// Of a `Decimal` that does not say: 29 digits before the point, and 9 after.
pub const DECIMAL: DataType = DataType::Decimal128(38, 9);
pub const TIME: DataType = DataType::Time64(TimeUnit::Microsecond);
pub const TIMESTAMP: DataType = DataType::Timestamp(TimeUnit::Microsecond, None);

pub fn timestamp_tz() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

pub fn list_of(item: DataType) -> DataType {
    DataType::List(Arc::new(Field::new("item", item, true)))
}

/// A schema, as it is served.
#[pyclass(name = "Schema", frozen)]
pub struct PySchema {
    pub schema: SchemaRef,
}

impl PySchema {
    pub fn served(&self) -> PyResult<(SchemaRef, Vec<u8>)> {
        let ipc = schema_ipc(&self.schema).map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok((Arc::clone(&self.schema), ipc))
    }
}

#[pymethods]
impl PySchema {
    /// Of `{column: type}`, or anything with `__arrow_c_schema__`.
    #[new]
    fn new(declared: &Bound<'_, PyAny>) -> PyResult<Self> {
        let schema = if let Ok(columns) = declared.cast::<PyDict>() {
            of_dict(columns)?
        } else if declared.hasattr("__arrow_c_schema__")? {
            of_arrow(declared)?
        } else {
            let given = declared.get_type();
            return Err(PyTypeError::new_err(format!(
                "a schema is a dict of column types, or an Arrow schema, not {}",
                given.name()?
            )));
        };
        Ok(Self { schema: Arc::new(served_schema(&schema)) })
    }

    /// That `rows` are of. What is read of a stream is only its schema.
    #[staticmethod]
    fn of_rows(what: &str, rows: &Bound<'_, PyAny>) -> PyResult<Self> {
        Ok(Self { schema: Arc::new(served_schema(&schema_of_rows(what, rows)?)) })
    }

    #[getter]
    fn names(&self) -> Vec<String> {
        self.schema.fields().iter().map(|f| f.name().clone()).collect()
    }
}

fn of_arrow(declared: &Bound<'_, PyAny>) -> PyResult<Schema> {
    let capsule = declared.call_method0("__arrow_c_schema__")?;
    let capsule = capsule.cast::<PyCapsule>()?;
    let schema = capsule.pointer_checked(Some(c"arrow_schema"))?.as_ptr() as *const FFI_ArrowSchema;
    // SAFETY: the capsule holds a live ArrowSchema, and outlives this borrow of it.
    Schema::try_from(unsafe { &*schema }).map_err(|e| PyValueError::new_err(e.to_string()))
}

fn of_dict(columns: &Bound<'_, PyDict>) -> PyResult<Schema> {
    if columns.is_empty() {
        return Err(PyValueError::new_err("a schema with no columns"));
    }
    let fields = columns.iter().map(|(name, declared)| {
        let name = column_name(&name)?;
        let data_type = of_type(&declared)?;
        let data_type = data_type.ok_or_else(|| {
            let shown = declared.repr().map(|r| r.to_string()).unwrap_or_default();
            PyValueError::new_err(format!(
                "{name}: {shown} is not a type: expected bool, int, float, str, bytes, date, time, datetime, Decimal, \
                 a list of one, or the name of a SQL type"
            ))
        })?;
        Ok(Field::new(name, data_type, true))
    });
    Ok(Schema::new(fields.collect::<PyResult<Vec<_>>>()?))
}

pub fn column_name(name: &Bound<'_, PyAny>) -> PyResult<String> {
    name.extract().map_err(|_| PyTypeError::new_err("the name of a column is a str"))
}

fn of_type(declared: &Bound<'_, PyAny>) -> PyResult<Option<DataType>> {
    let py = declared.py();
    if let Ok(name) = declared.cast::<PyString>() {
        return Ok(of_sql(&name.to_cow()?));
    }
    let datetime = py.import("datetime")?;
    for (python, data_type) in [
        (py.get_type::<PyBool>().into_any(), DataType::Boolean),
        (py.get_type::<PyInt>().into_any(), DataType::Int64),
        (py.get_type::<PyFloat>().into_any(), DataType::Float64),
        (py.get_type::<PyString>().into_any(), DataType::Utf8),
        (py.get_type::<PyBytes>().into_any(), DataType::Binary),
        (datetime.getattr("date")?, DataType::Date32),
        (datetime.getattr("time")?, TIME),
        (datetime.getattr("datetime")?, TIMESTAMP),
        (py.import("decimal")?.getattr("Decimal")?, DECIMAL),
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
    Ok(of_type(&item)?.map(list_of))
}

fn of_sql(name: &str) -> Option<DataType> {
    let name = name.trim().to_ascii_uppercase();
    if let Some(item) = name.strip_suffix("[]") {
        return of_sql(item).map(list_of);
    }
    Some(match name.as_str() {
        "BOOLEAN" => DataType::Boolean,
        "TINYINT" => DataType::Int8,
        "SMALLINT" => DataType::Int16,
        "INTEGER" => DataType::Int32,
        "BIGINT" => DataType::Int64,
        "FLOAT" => DataType::Float32,
        "DOUBLE" => DataType::Float64,
        "VARCHAR" => DataType::Utf8,
        "BLOB" => DataType::Binary,
        "DATE" => DataType::Date32,
        "TIME" => TIME,
        "TIMESTAMP" => TIMESTAMP,
        "TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE" => timestamp_tz(),
        "DECIMAL" => DECIMAL,
        other => {
            let size = other.strip_prefix("DECIMAL")?.trim_start().strip_prefix('(')?.strip_suffix(')')?;
            let (precision, scale) = size.split_once(',').unwrap_or((size, "0"));
            let (precision, scale) = (precision.trim().parse::<u8>().ok()?, scale.trim().parse::<i8>().ok()?);
            if !(1..=38).contains(&precision) || !(0..=precision as i8).contains(&scale) {
                return None;
            }
            DataType::Decimal128(precision, scale)
        }
    })
}
