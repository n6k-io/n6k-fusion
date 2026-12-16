use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, UNIX_EPOCH};

use n6k_fusion_core::database::Database;
use n6k_fusion_core::datafusion_common::ScalarValue;
use n6k_fusion_core::grants::{Governed, GrantSpec, Include};
use n6k_fusion_core::memory::ServerMemory;
use n6k_fusion_crossing::connection::{self, Connection};
use n6k_fusion_crossing::event::{Event, Events, Kind, Outcome};
use n6k_fusion_crossing::frame::{FRAME_TYPES, HELLO_TIMEOUT_MS, OPS, PENDING_INTERVAL_MS, PROTOCOL_VERSION};
use n6k_fusion_crossing::served::Served;
use n6k_fusion_crossing::Sent;
use n6k_fusion_provider_files::FilesDatabase;
use n6k_fusion_provider_postgres::SqlDatabase;
use n6k_fusion_provider_python::{PyFunctionDatabase, scalar_to_python, scan_database};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict};
use tokio::sync::Mutex;
use tokio::sync::mpsc::{Receiver, UnboundedReceiver, unbounded_channel};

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

fn event_to_python<'py>(py: Python<'py>, event: &Event) -> PyResult<Bound<'py, PyDict>> {
    let context = PyDict::new(py);
    for (name, value) in event.context.iter() {
        context.set_item(name, scalar_to_python(py, value)?)?;
    }
    let fields = PyDict::new(py);
    let kind = match event.kind {
        Kind::Connection => "connection",
        Kind::Transaction => "transaction",
        Kind::Statement => "statement",
        Kind::Request => "request",
    };
    let outcome = match event.outcome {
        Outcome::Ok => "ok",
        Outcome::Error => "error",
        Outcome::Cancelled => "cancelled",
        Outcome::Idle => "idle",
    };
    fields.set_item("kind", kind)?;
    fields.set_item("context", context)?;
    fields.set_item("catalog", event.catalog.as_deref())?;
    fields.set_item("verb", event.verb)?;
    fields.set_item("tables", &event.tables)?;
    fields.set_item("rows", event.rows)?;
    fields.set_item("started", event.started.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs_f64())?;
    fields.set_item("duration", event.duration.as_secs_f64())?;
    fields.set_item("outcome", outcome)?;
    fields.set_item("error", event.error.as_deref())?;
    fields.set_item("dropped", event.dropped)?;
    Ok(fields)
}

/// `(schema, table, verb, filter or None, check or None)`.
type GrantTuple = (String, String, String, Option<String>, Option<String>);

/// A Postgres database and the grants it is served under.
type Refreshable = (Arc<SqlDatabase>, Vec<GrantTuple>);

#[pyclass(name = "Server")]
struct PyServer {
    served: Arc<Served>,
    events: Option<Arc<Mutex<Receiver<Event>>>>,
    /// Those `refresh` can read again.
    postgres: StdMutex<HashMap<String, Refreshable>>,
}

#[pymethods]
impl PyServer {
    /// The limits are in bytes: for all clients together, and for each. `idle_timeout` is in seconds. With `events`,
    /// `next_event` is to be awaited over and over.
    #[new]
    fn new(memory_limit: usize, client_memory_limit: usize, idle_timeout: Option<f64>, events: bool) -> Self {
        let memory = ServerMemory::new(memory_limit, client_memory_limit);
        let (events, receiver) = if events {
            let (events, receiver) = Events::new();
            (events, Some(Arc::new(Mutex::new(receiver))))
        } else {
            (Events::default(), None)
        };
        Self {
            served: Arc::new(Served::within(memory, idle_timeout.map(Duration::from_secs_f64), events)),
            events: receiver,
            postgres: StdMutex::default(),
        }
    }

    /// `grants`: `GrantTuple`s; `None` for no grants, so everything is reachable.
    /// `include`: a condition on a client's context; `None` for a database that is there for all.
    #[pyo3(signature = (name, database, grants = None, include = None))]
    fn add(
        &self,
        name: &str,
        database: &PyFunctionDatabase,
        grants: Option<Vec<GrantTuple>>,
        include: Option<&str>,
    ) -> PyResult<()> {
        self.serve(name, Arc::clone(&database.inner) as Arc<dyn Database>, grants, include)
    }

    /// A database whose tables `scan(schema, table, columns, filters) -> pa.Table` computes; `insert`,
    /// `update`, `delete` and `merge` take committed writes, `None` for each it does not take.
    /// `tables` are `scan_database`'s.
    #[pyo3(signature = (name, tables, scan, insert = None, update = None, delete = None, merge = None, grants = None, include = None))]
    #[allow(clippy::too_many_arguments)]
    fn add_scanning(
        &self,
        name: &str,
        tables: Vec<(String, String, Vec<u8>, Vec<String>)>,
        scan: Py<PyAny>,
        insert: Option<Py<PyAny>>,
        update: Option<Py<PyAny>>,
        delete: Option<Py<PyAny>>,
        merge: Option<Py<PyAny>>,
        grants: Option<Vec<GrantTuple>>,
        include: Option<&str>,
    ) -> PyResult<()> {
        let database = scan_database(tables, scan, insert, update, delete, merge)?;
        self.serve(name, Arc::new(database), grants, include)
    }

    /// Connects now and opens every granted table; `params` are the Postgres `Connector`'s.
    fn add_postgres(
        &self,
        py: Python<'_>,
        name: &str,
        params: HashMap<String, String>,
        grants: Vec<GrantTuple>,
        include: Option<&str>,
    ) -> PyResult<()> {
        let tables = granted(&grants);
        let runtime = pyo3_async_runtimes::tokio::get_runtime();
        let database = py
            .detach(|| runtime.block_on(SqlDatabase::postgres(params, tables)))
            .map_err(|e| PyValueError::new_err(format!("{name}: {e}")))?;
        let database = Arc::new(database);
        self.serve(name, Arc::clone(&database) as Arc<dyn Database>, Some(grants.clone()), include)?;
        self.postgres.lock().expect("postgres lock poisoned").insert(name.to_owned(), (database, grants));
        Ok(())
    }

    /// `tables`: `(schema, table, path)`.
    #[pyo3(signature = (name, tables, grants = None, include = None))]
    fn add_files(
        &self,
        py: Python<'_>,
        name: &str,
        tables: Vec<(String, String, String)>,
        grants: Option<Vec<GrantTuple>>,
        include: Option<&str>,
    ) -> PyResult<()> {
        let runtime = pyo3_async_runtimes::tokio::get_runtime();
        let database = py
            .detach(|| runtime.block_on(FilesDatabase::open(tables)))
            .map_err(|e| PyValueError::new_err(format!("{name}: {e}")))?;
        self.serve(name, Arc::new(database), grants, include)
    }

    fn remove(&self, name: &str) -> PyResult<()> {
        self.served.remove(name).map_err(|e| PyValueError::new_err(e.to_string()))?;
        self.postgres.lock().expect("postgres lock poisoned").remove(name);
        Ok(())
    }

    /// A client was refused before it had a `Connection`.
    fn refused(&self, error: String) {
        self.served.events.refused(error);
    }

    /// Awaits the next `Event`, as its fields by name.
    fn next_event<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let events = self.events.clone().ok_or_else(|| PyValueError::new_err("this server keeps no events"))?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            match events.lock().await.recv().await {
                Some(event) => Python::attach(|py| event_to_python(py, &event).map(Bound::unbind)),
                None => Err(PyValueError::new_err("the server is gone")),
            }
        })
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
        self.served.replace(name, Arc::new(governed)).map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok(problems)
    }
}

fn granted(grants: &[GrantTuple]) -> Vec<(String, String)> {
    let mut tables: Vec<(String, String)> = grants.iter().map(|(s, t, ..)| (s.clone(), t.clone())).collect();
    tables.sort_unstable();
    tables.dedup();
    tables
}

fn specs(grants: Vec<GrantTuple>) -> Vec<GrantSpec> {
    grants
        .into_iter()
        .map(|(schema, table, verb, filter, check)| GrantSpec { schema, table, verb, filter, check })
        .collect()
}

impl PyServer {
    fn serve(
        &self,
        name: &str,
        inner: Arc<dyn Database>,
        grants: Option<Vec<GrantTuple>>,
        include: Option<&str>,
    ) -> PyResult<()> {
        let served: Arc<dyn Database> = match grants {
            None => inner,
            Some(grants) => Arc::new(Governed::new(inner, specs(grants)).map_err(PyValueError::new_err)?),
        };
        let include = include.map(Include::new).transpose();
        let include = include.map_err(|e| PyValueError::new_err(format!("{name}: {e}")))?;
        self.served.add(name, served, include).map_err(|e| PyValueError::new_err(e.to_string()))
    }
}

#[pyclass(name = "Connection")]
struct PyConnection {
    inner: Option<Connection>,
    outbound: Arc<Mutex<UnboundedReceiver<Sent>>>,
}

#[pymethods]
impl PyConnection {
    #[new]
    /// `context`: what the host knows of this client after its own auth. `text`: `mcp` or `jsonrpc`, if the host
    /// answers it.
    fn new(server: &PyServer, context: &Bound<'_, PyDict>, text: Option<&str>) -> PyResult<Self> {
        let mut values = BTreeMap::new();
        for (name, value) in context.iter() {
            let name: String = name.extract()?;
            let value = scalar_from_python(&name, &value)?;
            values.insert(name, value);
        }
        let (sender, receiver) = unbounded_channel();
        let runtime = pyo3_async_runtimes::tokio::get_runtime().handle().clone();
        let connection = Connection::new(Arc::clone(&server.served), Arc::new(values), runtime, sender);
        Ok(Self {
            inner: Some(match text {
                Some(name) => connection.with_text(name),
                None => connection,
            }),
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

    /// Whether the client offered `text`, once it has said hello.
    fn takes_text(&self) -> bool {
        self.inner.as_ref().is_some_and(Connection::takes_text)
    }

    /// Awaits the next frame to send that `receive` did not return; `None` once the connection is closed.
    fn next_frame<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let outbound = Arc::clone(&self.outbound);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let frame = outbound.lock().await.recv().await;
            Ok(frame.map(|f| Python::attach(|py| PyBytes::new(py, &f.bytes).unbind())))
        })
    }

    /// Stops every running statement.
    fn close(&mut self) {
        self.inner = None;
    }
}

/// What a client's first frame says it is; `None` if a `Connection` will refuse that frame.
#[pyfunction]
fn token_of(first: &[u8]) -> Option<String> {
    connection::token_of(first)
}

#[pyfunction]
fn hello_pending(py: Python<'_>) -> Bound<'_, PyBytes> {
    PyBytes::new(py, &connection::hello_pending())
}

#[pyfunction]
fn hello_err<'py>(py: Python<'py>, exception_type: &str, message: &str) -> Bound<'py, PyBytes> {
    PyBytes::new(py, &connection::hello_err(exception_type, message))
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
    m.add_function(wrap_pyfunction!(token_of, m)?)?;
    m.add_function(wrap_pyfunction!(hello_pending, m)?)?;
    m.add_function(wrap_pyfunction!(hello_err, m)?)?;
    m.add("PROTOCOL_VERSION", PROTOCOL_VERSION)?;
    m.add("PENDING_INTERVAL_MS", PENDING_INTERVAL_MS)?;
    m.add("HELLO_TIMEOUT_MS", HELLO_TIMEOUT_MS)?;
    m.add("FRAME_TYPES", FRAME_TYPES.iter().copied().collect::<HashMap<_, _>>())?;
    m.add("OPS", OPS.iter().copied().collect::<HashMap<_, _>>())?;
    Ok(())
}
