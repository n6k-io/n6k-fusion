use arrow::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use n6k_fusion_core::context;
use pyo3::BoundObject;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyCapsule, PyDict, PyList, PyString, PyTuple};
use rmpv::Value;

/// `function(*args)` with the running statement's connection context current, for
/// `n6k_fusion.context()`.
pub fn call<'py, A: IntoPyObject<'py, Target = PyTuple>>(
    py: Python<'py>,
    function: &Py<PyAny>,
    args: A,
) -> PyResult<Bound<'py, PyAny>> {
    let values = PyDict::new(py);
    if let Some(context) = context::current() {
        for (name, value) in context.iter() {
            values.set_item(name, scalar_to_python(py, value)?)?;
        }
    }
    let args: Bound<'py, PyTuple> = args.into_pyobject(py).map_err(Into::into)?.into_bound();
    py.import("n6k_fusion._context")?.getattr("_call")?.call1((values, function.bind(py), args))
}

fn scalar_to_python<'py>(py: Python<'py>, value: &ScalarValue) -> PyResult<Bound<'py, PyAny>> {
    Ok(match value {
        ScalarValue::Null => py.None().into_bound(py),
        ScalarValue::Boolean(Some(v)) => PyBool::new(py, *v).to_owned().into_any(),
        ScalarValue::Int64(Some(v)) => v.into_pyobject(py)?.into_any(),
        ScalarValue::Float64(Some(v)) => v.into_pyobject(py)?.into_any(),
        ScalarValue::Utf8(Some(v)) => PyString::new(py, v).into_any(),
        other => return Err(PyValueError::new_err(format!("context value {other:?} has no Python form"))),
    })
}

/// Batches of anything with `__arrow_c_stream__` (a `pa.Table`).
pub fn batches_of(table: &Bound<'_, PyAny>) -> PyResult<Vec<RecordBatch>> {
    let capsule = table.call_method0("__arrow_c_stream__")?;
    let capsule = capsule.cast::<PyCapsule>()?;
    let stream = capsule.pointer_checked(Some(c"arrow_array_stream"))?.as_ptr() as *mut FFI_ArrowArrayStream;
    // SAFETY: the capsule holds a live ArrowArrayStream; from_raw moves it out and leaves a released one behind.
    let reader =
        unsafe { RecordBatchStreamReader::from_raw(stream) }.map_err(|e| PyValueError::new_err(e.to_string()))?;
    reader
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| PyValueError::new_err(e.to_string()))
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
