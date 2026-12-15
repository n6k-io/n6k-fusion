use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use n6k_fusion_core::context;
use n6k_fusion_core::datafusion_common::ScalarValue;
use pyo3::BoundObject;
use pyo3::types::PyTuple;

use std::sync::Mutex as StdMutex;

use arrow::datatypes::SchemaRef;
use arrow::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use arrow::record_batch::RecordBatchIterator;
use n6k_fusion_core::arrow::ipc::convert::try_schema_from_ipc_buffer;
use n6k_fusion_core::arrow::record_batch::RecordBatch;
use n6k_fusion_core::database::{
    Database, Deleter, FunctionDatabase, FunctionTable, Inserter, Param, Rpc, RpcFunction, TableFunction,
    Updater,
};
use n6k_fusion_core::connection::Connection;
use n6k_fusion_core::frame::{FRAME_TYPES, OPS, PROTOCOL_VERSION};
use n6k_fusion_core::grants::{GrantSpec, Governed};
use n6k_fusion_core::scan::{FilterHint, HintValue, ScanDatabase, ScanTable, Scanner, Writes};
use n6k_fusion_core::served::Served;
use n6k_fusion_core::sql::SqlDatabase;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyCapsule, PyDict, PyList, PyString};
use rmpv::Value;
use tokio::sync::Mutex;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

/// `function(*args)` with the running statement's connection context current, for
/// `n6k_fusion.context()`.
fn call<'py, A: IntoPyObject<'py, Target = PyTuple>>(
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

/// A context value from the host: `str`, `int`, `float`, `bool` or `None`.
fn scalar_from_python(name: &str, value: &Bound<'_, PyAny>) -> PyResult<ScalarValue> {
    if value.is_none() {
        Ok(ScalarValue::Null)
    } else if let Ok(v) = value.cast::<PyBool>() {
        Ok(ScalarValue::Boolean(Some(v.is_true())))
    } else if let Ok(v) = value.extract::<i64>() {
        Ok(ScalarValue::Int64(Some(v)))
    } else if let Ok(v) = value.extract::<f64>() {
        Ok(ScalarValue::Float64(Some(v)))
    } else if let Ok(v) = value.extract::<String>() {
        Ok(ScalarValue::Utf8(Some(v)))
    } else {
        Err(PyValueError::new_err(format!(
            "context value {name:?} must be str, int, float, bool or None, not {}",
            value.get_type().name()?
        )))
    }
}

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
        Python::attach(|py| batches_of(call(py, &self.function, ())?.as_ref())).map_err(|e| e.to_string())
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
        Python::attach(|py| -> PyResult<()> {
            call(py, &self.function, (rows_for_python(py, schema, batches)?,))?;
            Ok(())
        })
        .map_err(|e| e.to_string())
    }
}

/// `function(rows: ArrowStream, columns: list[str])`, `function(keys: ArrowStream)`.
struct PyWriteFunction {
    function: Py<PyAny>,
}

impl Updater for PyWriteFunction {
    fn update(&self, rows: SchemaRef, batches: Vec<RecordBatch>, columns: Vec<String>) -> Result<(), String> {
        Python::attach(|py| -> PyResult<()> {
            call(py, &self.function, (rows_for_python(py, rows, batches)?, columns))?;
            Ok(())
        })
        .map_err(|e| e.to_string())
    }
}

impl Deleter for PyWriteFunction {
    fn delete(&self, keys: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        Python::attach(|py| -> PyResult<()> {
            call(py, &self.function, (rows_for_python(py, keys, batches)?,))?;
            Ok(())
        })
        .map_err(|e| e.to_string())
    }
}

fn rows_for_python(py: Python<'_>, schema: SchemaRef, batches: Vec<RecordBatch>) -> PyResult<Py<PyArrowStream>> {
    let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
    Py::new(
        py,
        PyArrowStream {
            stream: StdMutex::new(Some(FFI_ArrowArrayStream::new(Box::new(reader)))),
        },
    )
}

/// `scan(schema, table, columns, filters) -> pa.Table`, `insert(schema, table, rows)`,
/// `update(schema, table, rows, columns)`, `delete(schema, table, keys)`.
struct PyScanner {
    scan: Py<PyAny>,
    insert: Option<Py<PyAny>>,
    update: Option<Py<PyAny>>,
    delete: Option<Py<PyAny>>,
}

impl Scanner for PyScanner {
    fn scan(
        &self,
        schema: &str,
        table: &str,
        columns: Vec<String>,
        filters: Vec<FilterHint>,
    ) -> Result<Vec<RecordBatch>, String> {
        Python::attach(|py| -> PyResult<Vec<RecordBatch>> {
            let hints = filters
                .into_iter()
                .map(|f| {
                    let value = match f.value {
                        HintValue::Int(v) => v.into_pyobject(py)?.into_any(),
                        HintValue::Float(v) => v.into_pyobject(py)?.into_any(),
                        HintValue::Str(v) => PyString::new(py, &v).into_any(),
                        HintValue::Bool(v) => PyBool::new(py, v).to_owned().into_any(),
                    };
                    Ok((f.column, f.op, value))
                })
                .collect::<PyResult<Vec<_>>>()?;
            batches_of(call(py, &self.scan, (schema, table, columns, hints))?.as_ref())
        })
        .map_err(|e| e.to_string())
    }

    fn insert(&self, schema: &str, table: &str, rows: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        let insert = self.insert.as_ref().ok_or("this database takes no inserts")?;
        Python::attach(|py| -> PyResult<()> {
            call(py, insert, (schema, table, rows_for_python(py, rows, batches)?))?;
            Ok(())
        })
        .map_err(|e| e.to_string())
    }

    fn update(
        &self,
        schema: &str,
        table: &str,
        rows: SchemaRef,
        batches: Vec<RecordBatch>,
        columns: Vec<String>,
    ) -> Result<(), String> {
        let update = self.update.as_ref().ok_or("this database takes no updates")?;
        Python::attach(|py| -> PyResult<()> {
            call(py, update, (schema, table, rows_for_python(py, rows, batches)?, columns))?;
            Ok(())
        })
        .map_err(|e| e.to_string())
    }

    fn delete(&self, schema: &str, table: &str, keys: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        let delete = self.delete.as_ref().ok_or("this database takes no deletes")?;
        Python::attach(|py| -> PyResult<()> {
            call(py, delete, (schema, table, rows_for_python(py, keys, batches)?))?;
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
            batches_of(call(py, &self.function, (kwargs,))?.as_ref())
        })
        .map_err(|e| e.to_string())
    }
}

/// `(schema, table, verb, filter or None)`.
type GrantTuple = (String, String, String, Option<String>);

/// A Postgres database and the grants it is served under.
type Refreshable = (Arc<SqlDatabase>, Vec<GrantTuple>);

#[pyclass(name = "Server")]
struct PyServer {
    served: Arc<Served>,
    /// Those `refresh` can read again.
    postgres: StdMutex<HashMap<String, Refreshable>>,
}

#[pymethods]
impl PyServer {
    #[new]
    fn new() -> Self {
        Self {
            served: Arc::default(),
            postgres: StdMutex::default(),
        }
    }

    /// `grants`: `(schema, table, verb, filter or None)`; `None` for no grants, so everything is reachable.
    #[pyo3(signature = (name, database, grants = None))]
    fn add(&self, name: &str, database: &PyFunctionDatabase, grants: Option<Vec<GrantTuple>>) -> PyResult<()> {
        self.serve(name, Arc::clone(&database.inner) as Arc<dyn Database>, grants)
    }

    /// A database whose tables `scan(schema, table, columns, filters) -> pa.Table` computes; `insert`,
    /// `update` and `delete` take committed writes, `None` for each it does not take.
    /// `tables`: `(schema, table, schema IPC, primary keys)`.
    #[pyo3(signature = (name, tables, scan, insert = None, update = None, delete = None, grants = None))]
    #[allow(clippy::too_many_arguments)]
    fn add_scanning(
        &self,
        name: &str,
        tables: Vec<(String, String, Vec<u8>, Vec<String>)>,
        scan: Py<PyAny>,
        insert: Option<Py<PyAny>>,
        update: Option<Py<PyAny>>,
        delete: Option<Py<PyAny>>,
        grants: Option<Vec<GrantTuple>>,
    ) -> PyResult<()> {
        let tables = tables
            .into_iter()
            .map(|(schema, name, schema_ipc, primary_keys)| {
                let arrow_schema =
                    try_schema_from_ipc_buffer(&schema_ipc).map_err(|e| PyValueError::new_err(e.to_string()))?;
                Ok(ScanTable {
                    schema,
                    name,
                    arrow_schema: Arc::new(arrow_schema),
                    schema_ipc,
                    primary_keys,
                })
            })
            .collect::<PyResult<Vec<_>>>()?;
        let writes = Writes {
            insert: insert.is_some(),
            update: update.is_some(),
            delete: delete.is_some(),
        };
        let scanner = Arc::new(PyScanner {
            scan,
            insert,
            update,
            delete,
        });
        self.serve(name, Arc::new(ScanDatabase::new(tables, scanner, writes)), grants)
    }

    /// Connects now and opens every granted table; `params` are the pool's (`host`, `port`, `user`, `pass`,
    /// `db`, `sslmode`).
    fn add_postgres(
        &self,
        py: Python<'_>,
        name: &str,
        params: HashMap<String, String>,
        grants: Vec<GrantTuple>,
    ) -> PyResult<()> {
        let tables = granted(&grants);
        let runtime = pyo3_async_runtimes::tokio::get_runtime();
        let database = py
            .detach(|| runtime.block_on(SqlDatabase::postgres(params, tables)))
            .map_err(|e| PyValueError::new_err(format!("{name}: {e}")))?;
        let database = Arc::new(database);
        self.serve(name, Arc::clone(&database) as Arc<dyn Database>, Some(grants.clone()))?;
        self.postgres.lock().expect("postgres lock poisoned").insert(name.to_owned(), (database, grants));
        Ok(())
    }

    /// Reads a Postgres database's tables again. Returns why any that are granted are not served.
    fn refresh(&self, py: Python<'_>, name: &str) -> PyResult<Vec<String>> {
        let known = self.postgres.lock().expect("postgres lock poisoned").get(name).cloned();
        let (before, grants) =
            known.ok_or_else(|| PyValueError::new_err(format!("no Postgres database named {name} is served")))?;
        let runtime = pyo3_async_runtimes::tokio::get_runtime();
        let (database, mut problems) = py
            .detach(|| runtime.block_on(before.reopened(granted(&grants))))
            .map_err(|e| PyValueError::new_err(format!("{name}: {e}")))?;
        let database = Arc::new(database);
        let inner = Arc::clone(&database) as Arc<dyn Database>;
        let (governed, misfits) = Governed::of_those_that_fit(&inner, specs(grants.clone()));
        problems.extend(misfits);
        self.postgres.lock().expect("postgres lock poisoned").insert(name.to_owned(), (database, grants));
        self.served.replace(name, Arc::new(governed));
        Ok(problems)
    }
}

fn granted(grants: &[GrantTuple]) -> Vec<(String, String)> {
    let mut tables: Vec<(String, String)> = grants.iter().map(|(s, t, _, _)| (s.clone(), t.clone())).collect();
    tables.sort_unstable();
    tables.dedup();
    tables
}

fn specs(grants: Vec<GrantTuple>) -> Vec<GrantSpec> {
    grants
        .into_iter()
        .map(|(schema, table, verb, filter)| GrantSpec { schema, table, verb, filter })
        .collect()
}

impl PyServer {
    fn serve(&self, name: &str, inner: Arc<dyn Database>, grants: Option<Vec<GrantTuple>>) -> PyResult<()> {
        let served: Arc<dyn Database> = match grants {
            None => inner,
            Some(grants) => Arc::new(Governed::new(inner, specs(grants)).map_err(PyValueError::new_err)?),
        };
        self.served.add(name, served).map_err(|e| PyValueError::new_err(e.to_string()))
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

    #[pyo3(signature = (schema, name, schema_ipc, primary_keys, function, on_insert = None, on_update = None, on_delete = None))]
    #[allow(clippy::too_many_arguments)]
    fn add_table(
        &self,
        schema: &str,
        name: &str,
        schema_ipc: Vec<u8>,
        primary_keys: Vec<String>,
        function: Py<PyAny>,
        on_insert: Option<Py<PyAny>>,
        on_update: Option<Py<PyAny>>,
        on_delete: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        let arrow_schema = try_schema_from_ipc_buffer(&schema_ipc).map_err(|e| PyValueError::new_err(e.to_string()))?;
        let table = FunctionTable {
            schema_ipc,
            schema: Arc::new(arrow_schema),
            primary_keys,
            function: Arc::new(PyTableFunction { function }),
            inserter: on_insert.map(|function| Arc::new(PyInserter { function }) as Arc<dyn Inserter>),
            updater: on_update.map(|function| Arc::new(PyWriteFunction { function }) as Arc<dyn Updater>),
            deleter: on_delete.map(|function| Arc::new(PyWriteFunction { function }) as Arc<dyn Deleter>),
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
    /// `context`: what the host knows of this client after its own auth.
    fn new(server: &PyServer, context: &Bound<'_, PyDict>) -> PyResult<Self> {
        let mut values = BTreeMap::new();
        for (name, value) in context.iter() {
            let name: String = name.extract()?;
            let value = scalar_from_python(&name, &value)?;
            values.insert(name, value);
        }
        let (sender, receiver) = unbounded_channel();
        let runtime = pyo3_async_runtimes::tokio::get_runtime().handle().clone();
        Ok(Self {
            inner: Some(Connection::new(Arc::clone(&server.served), Arc::new(values), runtime, sender)),
            outbound: Arc::new(Mutex::new(receiver)),
        })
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

/// Planning recurses into a client's plan, and an overflow kills the process. A plan nests at most 128
/// deep (serde_json's limit), which a debug build's frames carry well past tokio's 2 MiB.
const WORKER_STACK: usize = 64 * 1024 * 1024;

#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    runtime.enable_all().thread_stack_size(WORKER_STACK);
    pyo3_async_runtimes::tokio::init(runtime);
    m.add_class::<PyServer>()?;
    m.add_class::<PyFunctionDatabase>()?;
    m.add_class::<PyConnection>()?;
    m.add("PROTOCOL_VERSION", PROTOCOL_VERSION)?;
    m.add("FRAME_TYPES", FRAME_TYPES.iter().copied().collect::<HashMap<_, _>>())?;
    m.add("OPS", OPS.iter().copied().collect::<HashMap<_, _>>())?;
    Ok(())
}
