use std::collections::HashMap;
use std::sync::Arc;

use std::sync::Mutex as StdMutex;

use arrow::datatypes::SchemaRef;
use arrow::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use arrow::record_batch::RecordBatchIterator;
use n6k_fusion_core::arrow::ipc::convert::try_schema_from_ipc_buffer;
use n6k_fusion_core::arrow::record_batch::RecordBatch;
use n6k_fusion_core::database::{
    Database, Databases, FunctionDatabase, FunctionTable, Inserter, Param, Rpc, RpcFunction, TableFunction,
};
use n6k_fusion_core::connection::Connection;
use n6k_fusion_core::frame::{FRAME_TYPES, OPS, PROTOCOL_VERSION};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyCapsule, PyDict, PyList, PyString};
use rmpv::Value;
use tokio::sync::Mutex;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

/// Batches of anything with `__arrow_c_stream__` (a `pa.Table`).
fn batches_of(table: &Bound<'_, PyAny>) -> PyResult<Vec<RecordBatch>> {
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

fn to_python<'py>(py: Python<'py>, value: &Value) -> PyResult<Bound<'py, PyAny>> {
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

struct PyTableFunction {
    function: Py<PyAny>,
}

impl TableFunction for PyTableFunction {
    fn batches(&self) -> Result<Vec<RecordBatch>, String> {
        Python::attach(|py| batches_of(self.function.bind(py).call0()?.as_ref())).map_err(|e| e.to_string())
    }
}

/// Rows for Python, read once through the Arrow PyCapsule interface (`pa.table(stream)`).
#[pyclass(name = "ArrowStream")]
struct PyArrowStream {
    stream: StdMutex<Option<FFI_ArrowArrayStream>>,
}

#[pymethods]
impl PyArrowStream {
    #[pyo3(signature = (requested_schema = None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_schema;
        let stream = self
            .stream
            .try_lock()
            .ok()
            .and_then(|mut s| s.take())
            .ok_or_else(|| PyValueError::new_err("this stream was already read"))?;
        PyCapsule::new_with_value(py, stream, c"arrow_array_stream")
    }
}

/// `function(rows: ArrowStream)`.
struct PyInserter {
    function: Py<PyAny>,
}

impl Inserter for PyInserter {
    fn insert(&self, schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
        let stream = FFI_ArrowArrayStream::new(Box::new(reader));
        Python::attach(|py| -> PyResult<()> {
            let rows = Py::new(
                py,
                PyArrowStream {
                    stream: StdMutex::new(Some(stream)),
                },
            )?;
            self.function.bind(py).call1((rows,))?;
            Ok(())
        })
        .map_err(|e| e.to_string())
    }
}

/// `function(kwargs: dict) -> pa.Table`.
struct PyRpc {
    function: Py<PyAny>,
}

impl RpcFunction for PyRpc {
    fn call(&self, args: Vec<(String, Value)>) -> Result<Vec<RecordBatch>, String> {
        Python::attach(|py| -> PyResult<Vec<RecordBatch>> {
            let kwargs = PyDict::new(py);
            for (name, value) in &args {
                kwargs.set_item(name, to_python(py, value)?)?;
            }
            batches_of(self.function.bind(py).call1((kwargs,))?.as_ref())
        })
        .map_err(|e| e.to_string())
    }
}

#[pyclass(name = "Server")]
struct PyServer {
    databases: Databases,
}

#[pymethods]
impl PyServer {
    #[new]
    fn new() -> Self {
        Self {
            databases: Arc::default(),
        }
    }

    fn add(&self, name: &str, database: &PyFunctionDatabase) -> PyResult<()> {
        let mut databases = self.databases.write().expect("databases lock poisoned");
        if databases.contains_key(name) {
            return Err(PyValueError::new_err(format!("a database named {name} is already added")));
        }
        databases.insert(name.to_owned(), Arc::clone(&database.inner) as Arc<dyn Database>);
        Ok(())
    }
}

#[pyclass(name = "FunctionDatabase")]
struct PyFunctionDatabase {
    inner: Arc<FunctionDatabase>,
}

#[pymethods]
impl PyFunctionDatabase {
    #[new]
    fn new() -> Self {
        Self {
            inner: Arc::default(),
        }
    }

    #[pyo3(signature = (schema, name, schema_ipc, primary_keys, function, on_insert = None))]
    fn add_table(
        &self,
        schema: &str,
        name: &str,
        schema_ipc: Vec<u8>,
        primary_keys: Vec<String>,
        function: Py<PyAny>,
        on_insert: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        let arrow_schema = try_schema_from_ipc_buffer(&schema_ipc).map_err(|e| PyValueError::new_err(e.to_string()))?;
        let table = FunctionTable {
            schema_ipc,
            schema: Arc::new(arrow_schema),
            primary_keys,
            function: Arc::new(PyTableFunction { function }),
            inserter: on_insert.map(|function| Arc::new(PyInserter { function }) as Arc<dyn Inserter>),
        };
        self.inner
            .add_table(schema, name, table)
            .map_err(|e| PyValueError::new_err(e.to_string()))
    }

    /// `params`: `(name, DuckDB type, default SQL text or None)`.
    fn add_rpc(
        &self,
        schema: &str,
        name: &str,
        params: Vec<(String, String, Option<String>)>,
        returns_ipc: Vec<u8>,
        function: Py<PyAny>,
    ) -> PyResult<()> {
        let returns = try_schema_from_ipc_buffer(&returns_ipc).map_err(|e| PyValueError::new_err(e.to_string()))?;
        let rpc = Rpc {
            params: params
                .into_iter()
                .map(|(name, type_name, default)| Param {
                    name,
                    type_name,
                    default,
                })
                .collect(),
            returns: Arc::new(returns),
            function: Arc::new(PyRpc { function }),
        };
        self.inner
            .add_rpc(schema, name, rpc)
            .map_err(|e| PyValueError::new_err(e.to_string()))
    }
}

#[pyclass(name = "Connection")]
struct PyConnection {
    inner: Option<Connection>,
    outbound: Arc<Mutex<UnboundedReceiver<Vec<u8>>>>,
}

#[pymethods]
impl PyConnection {
    #[new]
    fn new(server: &PyServer) -> Self {
        let (sender, receiver) = unbounded_channel();
        let runtime = pyo3_async_runtimes::tokio::get_runtime().handle().clone();
        Self {
            inner: Some(Connection::new(Arc::clone(&server.databases), runtime, sender)),
            outbound: Arc::new(Mutex::new(receiver)),
        }
    }

    /// `(frames to send, close the socket after sending them)`.
    fn receive<'py>(&mut self, py: Python<'py>, frame: &[u8]) -> PyResult<(Vec<Bound<'py, PyBytes>>, bool)> {
        let connection = self.inner.as_mut().ok_or_else(|| PyValueError::new_err("connection is closed"))?;
        let (frames, close) = match connection.receive(frame) {
            Ok(frames) => (frames, false),
            Err((frames, _)) => (frames, true),
        };
        Ok((frames.iter().map(|f| PyBytes::new(py, f)).collect(), close))
    }

    /// Awaits the next frame a link sends; `None` once the connection is closed.
    fn next_frame<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let outbound = Arc::clone(&self.outbound);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let frame = outbound.lock().await.recv().await;
            Ok(frame.map(|f| Python::attach(|py| PyBytes::new(py, &f).unbind())))
        })
    }

    /// Stops every running statement.
    fn close(&mut self) {
        self.inner = None;
    }
}

#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyServer>()?;
    m.add_class::<PyFunctionDatabase>()?;
    m.add_class::<PyConnection>()?;
    m.add("PROTOCOL_VERSION", PROTOCOL_VERSION)?;
    m.add("FRAME_TYPES", FRAME_TYPES.iter().copied().collect::<HashMap<_, _>>())?;
    m.add("OPS", OPS.iter().copied().collect::<HashMap<_, _>>())?;
    Ok(())
}
