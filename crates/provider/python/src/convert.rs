use arrow::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::ScalarValue;
use n6k_fusion_core::context;
use n6k_fusion_core::memory::Kept;
use pyo3::BoundObject;
use pyo3::exceptions::{PyMemoryError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyCapsule, PyDict, PyList, PyString, PyTuple};
use rmpv::Value;

/// What a column is served as: a client reads text, but not each way Arrow holds it.
fn served_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::Dictionary(_, values) => served_type(values),
        other => other.clone(),
    }
}

pub fn served_schema(schema: &Schema) -> Schema {
    let fields = schema.fields().iter().map(|f| f.as_ref().clone().with_data_type(served_type(f.data_type())));
    Schema::new_with_metadata(fields.collect::<Vec<_>>(), schema.metadata().clone())
}

fn served_batch(batch: &RecordBatch) -> Result<RecordBatch, ArrowError> {
    let schema = served_schema(&batch.schema());
    let columns = batch.columns().iter().zip(schema.fields()).map(|(values, field)| cast(values, field.data_type()));
    let columns = columns.collect::<Result<Vec<_>, _>>()?;
    let count = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(schema.into(), columns, &count)
}

/// `work` with the running statement's connection context current, for `n6k_fusion.context()`.
fn in_context<T>(py: Python<'_>, work: impl FnOnce() -> PyResult<T>) -> PyResult<T> {
    let values = PyDict::new(py);
    if let Some(scope) = context::current() {
        for (name, value) in scope.context.iter() {
            values.set_item(name, scalar_to_python(py, value)?)?;
        }
    }
    let current = py.import("n6k_fusion._context")?.getattr("_current")?;
    let token = current.call_method1("set", (values,))?;
    let done = work();
    current.call_method1("reset", (token,))?;
    done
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

/// The batches `function(*args)` returns. A reader's are made as they are read, by the host's code.
pub fn call_for_batches<'py, A: IntoPyObject<'py, Target = PyTuple>>(
    py: Python<'py>,
    function: &Py<PyAny>,
    args: A,
) -> PyResult<Vec<RecordBatch>> {
    let args: Bound<'py, PyTuple> = args.into_pyobject(py).map_err(Into::into)?.into_bound();
    in_context(py, || batches_of(&function.bind(py).call1(args)?))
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

/// Batches of anything with `__arrow_c_stream__` (a `pa.Table`, a `pa.RecordBatchReader`), as far as the client's memory goes.
pub fn batches_of(table: &Bound<'_, PyAny>) -> PyResult<Vec<RecordBatch>> {
    let capsule = table.call_method0("__arrow_c_stream__")?;
    let capsule = capsule.cast::<PyCapsule>()?;
    let stream = capsule.pointer_checked(Some(c"arrow_array_stream"))?.as_ptr() as *mut FFI_ArrowArrayStream;
    // SAFETY: the capsule holds a live ArrowArrayStream; from_raw moves it out and leaves a released one behind.
    let reader =
        unsafe { RecordBatchStreamReader::from_raw(stream) }.map_err(|e| PyValueError::new_err(e.to_string()))?;
    let mut kept = Kept::default();
    let mut batches = Vec::new();
    for batch in reader {
        let batch = batch.and_then(|batch| served_batch(&batch)).map_err(|e| PyValueError::new_err(e.to_string()))?;
        kept.add(&batch).map_err(|e| PyMemoryError::new_err(e.to_string()))?;
        batches.push(batch);
    }
    Ok(batches)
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
