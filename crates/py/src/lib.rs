use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use n6k_fusion_core::database::{Database, Problems};
use n6k_fusion_core::datafusion_common::ScalarValue;
use n6k_fusion_core::functions::sql_type;
use n6k_fusion_core::grants::{Governed, GrantSpec, Include, VerbSpec};
use n6k_fusion_core::memory::ServerMemory;
use n6k_fusion_core::view::Viewed;
use n6k_fusion_crossing::Sent;
use n6k_fusion_crossing::connection::{self, Connection};
use n6k_fusion_crossing::event::{Event, Events, Kind, Outcome};
use n6k_fusion_crossing::frame::{FRAME_TYPES, HELLO_TIMEOUT_MS, OPS, PENDING_INTERVAL_MS, PROTOCOL_VERSION};
use n6k_fusion_crossing::served::{Entry, Served};
use n6k_fusion_provider_files::FilesDatabase;
use n6k_fusion_provider_n6k::{Listener, N6kDatabase, Remote, WebSocket};
use n6k_fusion_provider_postgres::SqlDatabase;
use n6k_fusion_provider_python::{
    PyFunctionDatabase, PyLoaded, PyRows, PySchema, Session, scalar_to_python, scan_database,
};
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

/// What each entry is of, `(schema, name)` or `None` for all, and its `(verb, filter or None, check or None)`s.
type Grants = Vec<(Option<(String, String)>, Vec<(String, Option<String>, Option<String>)>)>;

type DescribedTable = (String, String, bool, Vec<(String, String)>);
type DescribedRpc = (String, String, Vec<String>);

#[pyclass(name = "Database", frozen)]
struct PyDatabase {
    inner: Arc<dyn Database>,
}

impl PyDatabase {
    fn of(database: impl Database) -> Self {
        Self { inner: Arc::new(database) }
    }
}

/// Runs what opens a database, which may take its time.
fn opening<T: Send>(py: Python<'_>, work: impl Future<Output = Result<T, String>> + Send) -> PyResult<T> {
    let runtime = pyo3_async_runtimes::tokio::get_runtime();
    py.detach(|| runtime.block_on(work)).map_err(PyValueError::new_err)
}

#[pymethods]
impl PyDatabase {
    /// It as it is now, and what of it cannot be served: `(schema.name, why)`s.
    fn reopened(&self, py: Python<'_>) -> PyResult<(Self, Problems)> {
        let again = opening(py, self.inner.reopened())?;
        let (inner, problems) = again.unwrap_or_else(|| (Arc::clone(&self.inner), Problems::new()));
        Ok((Self { inner }, problems))
    }

    /// One of `open_files`, with one table more.
    fn with_file(&self, py: Python<'_>, table: (String, String, String)) -> PyResult<Self> {
        let files: Arc<dyn Any + Send + Sync> = Arc::clone(&self.inner) as _;
        let files = files.downcast::<FilesDatabase>().map_err(|_| PyValueError::new_err("not a database of files"))?;
        opening(py, files.added(table)).map(Self::of)
    }

    /// It with `views` too, `(schema, name, SQL)`s, and those that do not fit it: `(schema.name, why)`s.
    fn viewed(&self, py: Python<'_>, views: Vec<(String, String, String)>) -> PyResult<(Self, Problems)> {
        let viewed = py.detach(|| Viewed::of_those_that_fit(&self.inner, views));
        let (viewed, problems) = viewed.map_err(|e| PyValueError::new_err(e.strip_backtrace()))?;
        Ok((Self::of(viewed), problems))
    }

    /// Its tables, `(schema, name, is a view, [(column, SQL type)])`s, and its RPCs, `(schema, name, parameters)`s.
    fn described(&self) -> (Vec<DescribedTable>, Vec<DescribedRpc>) {
        let tables = self.inner.tables().into_iter().map(|table| {
            let columns = table.arrow_schema.fields().iter().map(|f| (f.name().clone(), sql_type(f.data_type())));
            let is_view = self.inner.view(&table.schema, &table.name).is_some();
            (table.schema, table.name, is_view, columns.collect())
        });
        let rpcs = self.inner.rpcs().into_iter();
        let rpcs = rpcs.map(|(schema, name, rpc)| (schema, name, rpc.params.iter().map(|p| p.name.clone()).collect()));
        (tables.collect(), rpcs.collect())
    }

    /// It as `grants` show it, and what of it they do not fit: `(schema.name, why)`s.
    fn governed(&self, grants: Grants) -> (Self, Problems) {
        let specs = grants.into_iter().map(|(on, verbs)| {
            let verbs = verbs.into_iter().map(|(verb, filter, check)| VerbSpec { verb, filter, check });
            GrantSpec { on, verbs: verbs.collect() }
        });
        let (governed, problems) = Governed::of_those_that_fit(&self.inner, specs.collect());
        (Self::of(governed), problems)
    }
}

/// Connects now; `params` are the Postgres `Connector`'s. `tables`: `(schema, table)`s, or `None` for all.
#[pyfunction]
#[pyo3(signature = (params, tables))]
fn open_postgres(
    py: Python<'_>,
    params: HashMap<String, String>,
    tables: Option<Vec<(String, String)>>,
) -> PyResult<PyDatabase> {
    opening(py, SqlDatabase::postgres(params, tables)).map(PyDatabase::of)
}

/// A remote n6k server. It is connected to when something is opened.
#[pyclass(name = "Remote", frozen)]
struct PyRemote {
    remote: Arc<Remote>,
    listener: Arc<Listener>,
}

#[pymethods]
impl PyRemote {
    #[new]
    fn new(url: &str, token: &str) -> PyResult<Self> {
        let remote = Remote::new(WebSocket::new(url).map_err(PyValueError::new_err)?, token);
        let _runtime = pyo3_async_runtimes::tokio::get_runtime().enter();
        let listener = Arc::new(Listener::new(&remote));
        Ok(Self { remote, listener })
    }

    #[getter]
    fn id(&self) -> u64 {
        self.remote.id()
    }

    /// And what of it cannot be served: `(schema.name, why)`s. From now on `next_change` tells of it.
    fn open(&self, py: Python<'_>, catalog: &str) -> PyResult<(PyDatabase, Problems)> {
        let opened = opening(py, async {
            self.listener.add(catalog).await.map_err(|e| e.to_string())?;
            N6kDatabase::open(&self.remote, catalog).await.map_err(|e| e.to_string())
        });
        opened.map(|(database, problems)| (PyDatabase::of(database), problems))
    }

    /// Waits for a catalog to change, and names it; `None` once this is closed.
    fn next_change(&self, py: Python<'_>) -> Option<String> {
        py.detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(self.listener.next()))
    }

    fn close(&self) {
        self.listener.close();
    }
}

/// `tables`: `(schema, table, path)`s.
#[pyfunction]
fn open_files(py: Python<'_>, tables: Vec<(String, String, String)>) -> PyResult<PyDatabase> {
    opening(py, FilesDatabase::open(tables)).map(PyDatabase::of)
}

/// A database whose tables `scan(schema, table, columns, filters)` computes; `insert`, `update`, `delete`
/// and `merge` take committed writes, `None` for each it does not take. `tables` are `scan_database`'s.
#[pyfunction]
#[pyo3(signature = (tables, scan, insert, update, delete, merge))]
fn open_scanning(
    tables: Vec<(String, String, Py<PySchema>, Vec<String>)>,
    scan: Py<PyAny>,
    insert: Option<Py<PyAny>>,
    update: Option<Py<PyAny>>,
    delete: Option<Py<PyAny>>,
    merge: Option<Py<PyAny>>,
) -> PyResult<PyDatabase> {
    scan_database(tables, scan, insert, update, delete, merge).map(PyDatabase::of)
}

/// The tables and RPCs there are in it, and those added to it later.
#[pyfunction]
fn open_functions(functions: &PyFunctionDatabase) -> PyDatabase {
    PyDatabase { inner: Arc::clone(&functions.inner) as _ }
}

/// What a `Server` lists under a name.
#[pyclass(name = "Entry", frozen)]
struct PyEntry(Arc<Entry>);

#[pyclass(name = "Server")]
struct PyServer {
    served: Arc<Served>,
    events: Option<Arc<Mutex<Receiver<Event>>>>,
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
        }
    }

    /// Lists `name`, which is opening until what this gives is `opened`, or `failed`. `include`: conditions on a
    /// client's context, which must all hold for the database to be there.
    fn add(&self, name: &str, include: Vec<String>) -> PyResult<PyEntry> {
        let include = include.iter().map(|sql| Include::new(sql)).collect::<Result<_, _>>();
        let include = include.map_err(|e| PyValueError::new_err(format!("{name}: {e}")))?;
        self.served.add(name, include).map(PyEntry).map_err(|e| PyValueError::new_err(e.to_string()))
    }

    /// `False` if `entry` has been removed.
    fn opened(&self, name: &str, entry: &PyEntry, database: &PyDatabase) -> bool {
        self.served.opened(name, &entry.0, Arc::clone(&database.inner))
    }

    /// `why` is for clients to read. `False` if `entry` has been removed.
    fn failed(&self, name: &str, entry: &PyEntry, why: String) -> bool {
        self.served.failed(name, &entry.0, why)
    }

    /// Serves `database` as `name` from now on, to whom it was served before.
    fn replace(&self, name: &str, database: &PyDatabase) -> PyResult<()> {
        self.served.replace(name, Arc::clone(&database.inner)).map_err(|e| PyValueError::new_err(e.to_string()))
    }

    /// Refuses statements on `name` with `why`, until it is replaced.
    fn fail(&self, name: &str, why: String) -> PyResult<()> {
        self.served.fail(name, why).map_err(|e| PyValueError::new_err(e.to_string()))
    }

    fn remove(&self, name: &str) -> PyResult<()> {
        self.served.remove(name).map_err(|e| PyValueError::new_err(e.to_string()))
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
}

#[pyclass(name = "Connection")]
struct PyConnection {
    inner: Option<Connection>,
    outbound: Arc<Mutex<UnboundedReceiver<Sent>>>,
}

#[pymethods]
impl PyConnection {
    #[new]
    /// `context`: what the host knows of this client after its own auth. `text`: those of `mcp` and `jsonrpc` that
    /// the host answers. `session`: what its callbacks keep for it.
    fn new(server: &PyServer, context: &Bound<'_, PyDict>, text: Vec<String>, session: Py<PyDict>) -> PyResult<Self> {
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
            inner: Some(connection.with_text(text).with_kept(Arc::new(Session(session)))),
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

    /// Those of `text` the client offered, once it has said hello.
    fn text(&self) -> Vec<String> {
        self.inner.as_ref().map(|connection| connection.text().to_vec()).unwrap_or_default()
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
    // Levels are not cached, so that they may be set at any time; what else logs in here is not for the host.
    let logger = pyo3_log::Logger::new(m.py(), pyo3_log::Caching::Loggers)?;
    let logger = logger.filter(log::LevelFilter::Off).filter_target("n6k_fusion".to_owned(), log::LevelFilter::Debug);
    logger.install().map_err(|e| PyValueError::new_err(e.to_string()))?;
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    runtime.enable_all().thread_stack_size(WORKER_STACK);
    pyo3_async_runtimes::tokio::init(runtime);
    m.add_class::<PyServer>()?;
    m.add_class::<PyEntry>()?;
    m.add_class::<PyDatabase>()?;
    m.add_class::<PyRemote>()?;
    m.add_class::<PyFunctionDatabase>()?;
    m.add_class::<PySchema>()?;
    m.add_class::<PyRows>()?;
    m.add_class::<PyLoaded>()?;
    m.add_class::<PyConnection>()?;
    m.add_function(wrap_pyfunction!(open_postgres, m)?)?;
    m.add_function(wrap_pyfunction!(open_files, m)?)?;
    m.add_function(wrap_pyfunction!(open_scanning, m)?)?;
    m.add_function(wrap_pyfunction!(open_functions, m)?)?;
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
