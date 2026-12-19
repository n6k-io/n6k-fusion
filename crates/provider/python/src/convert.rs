use std::fmt::Display;
use std::sync::Arc;

use arrow::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use datafusion::arrow::array::{ArrayRef, StringArray};
use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchReader};
use datafusion::common::ScalarValue;
use n6k_fusion_core::context::{self, outside_limits};
use n6k_fusion_core::memory::RowReservation;
use n6k_fusion_core::store::ScannedRows;
use n6k_fusion_core::types::{ColumnError, Columns};
use pyo3::BoundObject;
use pyo3::exceptions::{PyMemoryError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyCapsule, PyDict, PyList, PyString, PyTuple};
use rmpv::Value;

use crate::column::column;
use crate::schema::{PySchema, column_name};

/// What `n6k_fusion.session()` gives on a connection.
pub struct Session(pub Py<PyDict>);

/// `work` with the running statement's connection current, for `n6k_fusion.context()` and `session()`.
fn in_context<T>(py: Python<'_>, work: impl FnOnce() -> PyResult<T>) -> PyResult<T> {
    let values = PyDict::new(py);
    let mut session = PyDict::new(py);
    if let Some(scope) = context::current() {
        if let Some(kept) = scope.kept.as_deref().and_then(|kept| kept.downcast_ref::<Session>()) {
            session = kept.0.bind(py).clone();
        }
        for (name, value) in scope.context.iter() {
            values.set_item(name, scalar_to_python(py, value)?)?;
        }
    }
    let host = py.import("n6k_fusion._context")?;
    let token = host.call_method1("enter", (values, session))?;
    let done = work();
    host.call_method1("leave", (token,))?;
    done
}

/// What a client is told of an error in the host's code, which is logged with its traceback.
pub fn logged(error: &PyErr) -> String {
    let said = error.to_string();
    Python::attach(|py| {
        let log = || {
            let exc_info = PyDict::new(py);
            exc_info.set_item("exc_info", error.value(py))?;
            let logger = py.import("logging")?.call_method1("getLogger", ("n6k_fusion",))?;
            logger.call_method("error", ("a function of the host's raised",), Some(&exc_info))
        };
        if let Err(error) = log() {
            error.write_unraisable(py, None);
        }
    });
    said
}

/// `function(*args)`
pub fn call<'py, A: IntoPyObject<'py, Target = PyTuple>>(
    py: Python<'py>,
    function: &Py<PyAny>,
    args: A,
) -> PyResult<Bound<'py, PyAny>> {
    let args: Bound<'py, PyTuple> = args.into_pyobject(py).map_err(Into::into)?.into_bound();
    in_context(py, || function.bind(py).call1(args))
}

/// The rows `function(*args)` returns, as `Expected::batches_of` has them. A reader's are made as they are read, by the
/// host's code.
pub fn call_for_batches<'py, A: IntoPyObject<'py, Target = PyTuple>>(
    py: Python<'py>,
    function: &Py<PyAny>,
    args: A,
    expected: &Expected,
) -> PyResult<Vec<RecordBatch>> {
    let args: Bound<'py, PyTuple> = args.into_pyobject(py).map_err(Into::into)?.into_bound();
    in_context(py, || expected.batches_of(&function.bind(py).call1(args)?))
}

/// A context's value.
pub fn scalar_to_python<'py>(py: Python<'py>, value: &ScalarValue) -> PyResult<Bound<'py, PyAny>> {
    Ok(match value {
        ScalarValue::Null => py.None().into_bound(py),
        ScalarValue::Boolean(Some(v)) => PyBool::new(py, *v).to_owned().into_any(),
        ScalarValue::Int64(Some(v)) => v.into_pyobject(py)?.into_any(),
        ScalarValue::Float64(Some(v)) => v.into_pyobject(py)?.into_any(),
        ScalarValue::Utf8(Some(v)) => PyString::new(py, v).into_any(),
        other => return Err(PyValueError::new_err(format!("context value {other:?} has no Python form"))),
    })
}

/// Rows converted once, for every scan of a table that keeps them. Those of no client.
#[pyclass(name = "Loaded", frozen)]
pub struct PyLoaded {
    batches: Vec<RecordBatch>,
}

#[pymethods]
impl PyLoaded {
    #[new]
    fn new(what: &str, rows: &Bound<'_, PyAny>, returns: &PySchema) -> PyResult<Self> {
        let expected = Expected { what: what.to_owned(), columns: returns.columns.clone() };
        Ok(Self { batches: outside_limits(|| expected.batches_of(rows))? })
    }
}

/// The rows `function()` returns, which may be `Loaded`.
pub fn call_for_scan(py: Python<'_>, function: &Py<PyAny>, expected: &Expected) -> PyResult<ScannedRows> {
    in_context(py, || {
        let rows = function.bind(py).call0()?;
        if let Ok(loaded) = rows.cast::<PyLoaded>() {
            return Ok(ScannedRows { batches: loaded.get().batches.clone(), shared: true });
        }
        expected.batches_of(&rows).map(ScannedRows::from)
    })
}

/// What rows from the host are to be.
pub struct Expected {
    /// Who gives them, for errors.
    pub what: String,
    pub columns: Columns,
}

impl Expected {
    pub fn of(&self, columns: &[String]) -> Result<Expected, String> {
        let wanted = columns.iter().map(|c| self.columns.get(c).cloned().ok_or_else(|| format!("no column {c}")));
        Ok(Expected { what: self.what.clone(), columns: Columns::new(wanted.collect::<Result<_, _>>()?) })
    }

    /// Of a dict of columns, or anything with `__arrow_c_stream__`, as far as the client's memory goes. Columns are found
    /// by name, and others left out.
    pub fn batches_of(&self, rows: &Bound<'_, PyAny>) -> PyResult<Vec<RecordBatch>> {
        let mut kept = RowReservation::default();
        let mut batches = Vec::new();
        let mut keep = |batch: RecordBatch| {
            kept.add(&batch).map_err(|e| PyMemoryError::new_err(e.to_string()))?;
            batches.push(batch);
            Ok::<_, PyErr>(())
        };
        if let Ok(columns) = rows.cast::<PyDict>() {
            let names = columns.keys().iter().map(|name| column_name(&name)).collect::<PyResult<Vec<_>>>()?;
            self.find(&names)?;
            let arrays = self.columns.iter().map(|wanted| {
                let given = columns.get_item(&wanted.name)?.expect("it was found");
                let made = match wanted.unsupported {
                    Some(_) => as_text(&given),
                    None => column(&given, Some(&wanted.data_type)),
                };
                made.map_err(|e| wrong(&self.what, &wanted.name, e.value(rows.py())))
            });
            keep(self.batch(arrays.collect::<PyResult<_>>()?)?)?;
            return Ok(batches);
        }
        let reader = reader_of(&self.what, rows)?;
        let names: Vec<String> = reader.schema().fields().iter().map(|f| f.name().clone()).collect();
        let at = self.find(&names)?;
        for batch in reader {
            let batch = batch.and_then(|batch| batch.project(&at)).map_err(|e| PyValueError::new_err(e.to_string()))?;
            let fitted = self.columns.fit(&batch);
            keep(fitted.map_err(|ColumnError { column, error }| wrong(&self.what, &column, error))?)?;
        }
        Ok(batches)
    }

    /// Where each column is among `names`.
    fn find(&self, names: &[String]) -> PyResult<Vec<usize>> {
        let at: Option<Vec<usize>> =
            self.columns.iter().map(|column| names.iter().position(|name| *name == column.name)).collect();
        at.ok_or_else(|| {
            let wanted: Vec<&str> = self.columns.iter().map(|c| c.name.as_str()).collect();
            let returned = if names.is_empty() { "no columns".to_owned() } else { names.join(", ") };
            PyValueError::new_err(format!("{} returned {returned}, not {}", self.what, wanted.join(", ")))
        })
    }

    fn batch(&self, columns: Vec<ArrayRef>) -> PyResult<RecordBatch> {
        same_lengths(&self.what, self.columns.arrow(), &columns)?;
        RecordBatch::try_new(Arc::clone(self.columns.arrow()), columns)
            .map_err(|e| PyValueError::new_err(format!("{}: {e}", self.what)))
    }
}

fn wrong(what: &str, column: &str, why: impl Display) -> PyErr {
    PyValueError::new_err(format!("{what}: {column}: {why}"))
}

fn same_lengths(what: &str, schema: &Schema, columns: &[ArrayRef]) -> PyResult<()> {
    for (field, column) in schema.fields().iter().zip(columns) {
        if column.len() != columns[0].len() {
            return Err(PyValueError::new_err(format!(
                "{what}: {} has {} rows, and {} has {}",
                field.name(),
                column.len(),
                schema.field(0).name(),
                columns[0].len()
            )));
        }
    }
    Ok(())
}

/// Those of rows that `Expected::batches_of` takes.
pub fn columns_of_rows(what: &str, rows: &Bound<'_, PyAny>) -> PyResult<Columns> {
    Ok(Columns::of_table(&schema_of_rows(what, rows)?))
}

/// `given` as Python writes it.
fn as_text(given: &Bound<'_, PyAny>) -> PyResult<ArrayRef> {
    let texts = given.try_iter()?.map(|value| {
        let value = value?;
        if value.is_none() { Ok(None) } else { Ok(Some(value.str()?.extract::<String>()?)) }
    });
    Ok(Arc::new(StringArray::from(texts.collect::<PyResult<Vec<_>>>()?)))
}

fn schema_of_rows(what: &str, rows: &Bound<'_, PyAny>) -> PyResult<Schema> {
    let Ok(columns) = rows.cast::<PyDict>() else {
        return Ok(reader_of(what, rows)?.schema().as_ref().clone());
    };
    if columns.is_empty() {
        return Err(PyValueError::new_err(format!("{what} returned no columns")));
    }
    let mut fields = Vec::new();
    let mut arrays = Vec::new();
    for (name, values) in columns.iter() {
        let name = column_name(&name)?;
        let array = column(&values, None).map_err(|e| wrong(what, &name, e.value(rows.py())))?;
        fields.push(Field::new(name, array.data_type().clone(), true));
        arrays.push(array);
    }
    let schema = Schema::new(fields);
    same_lengths(what, &schema, &arrays)?;
    Ok(schema)
}

fn reader_of(what: &str, rows: &Bound<'_, PyAny>) -> PyResult<RecordBatchStreamReader> {
    if !rows.hasattr("__arrow_c_stream__")? {
        let given = rows.get_type();
        let given = if rows.is_none() { "None".to_owned() } else { given.name()?.to_string() };
        return Err(PyTypeError::new_err(format!("{what} returned {given}, not a dict of columns or an Arrow table")));
    }
    let capsule = rows.call_method0("__arrow_c_stream__")?;
    let capsule = capsule.cast::<PyCapsule>()?;
    let stream = capsule.pointer_checked(Some(c"arrow_array_stream"))?.as_ptr() as *mut FFI_ArrowArrayStream;
    // SAFETY: the capsule holds a live ArrowArrayStream; from_raw moves it out and leaves a released one behind.
    unsafe { RecordBatchStreamReader::from_raw(stream) }.map_err(|e| PyValueError::new_err(e.to_string()))
}

pub fn to_python<'py>(py: Python<'py>, value: &Value) -> PyResult<Bound<'py, PyAny>> {
    Ok(match value {
        Value::Nil => py.None().into_bound(py),
        Value::Boolean(b) => PyBool::new(py, *b).to_owned().into_any(),
        Value::Integer(i) => match (i.as_i64(), i.as_u64()) {
            (Some(i), _) => i.into_pyobject(py)?.into_any(),
            (None, Some(u)) => u.into_pyobject(py)?.into_any(),
            (None, None) => return Err(PyValueError::new_err("integer out of range")),
        },
        Value::F32(f) => f.into_pyobject(py)?.into_any(),
        Value::F64(f) => f.into_pyobject(py)?.into_any(),
        Value::String(s) => match s.as_str() {
            Some(s) => PyString::new(py, s).into_any(),
            None => return Err(PyValueError::new_err("string argument is not UTF-8")),
        },
        Value::Binary(b) => PyBytes::new(py, b).into_any(),
        Value::Array(items) => {
            PyList::new(py, items.iter().map(|v| to_python(py, v)).collect::<PyResult<Vec<_>>>()?)?.into_any()
        }
        Value::Map(entries) => {
            let dict = PyDict::new(py);
            for (k, v) in entries {
                dict.set_item(to_python(py, k)?, to_python(py, v)?)?;
            }
            dict.into_any()
        }
        Value::Ext(..) => return Err(PyValueError::new_err("msgpack extension values are not arguments")),
    })
}
