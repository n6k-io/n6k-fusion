use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use n6k_fusion_core::database::Database;
use n6k_fusion_core::datafusion_common::ScalarValue;
use n6k_fusion_core::grants::{Governed, GrantSpec};
use n6k_fusion_core::memory::ServerMemory;
use n6k_fusion_crossing::connection::Connection;
use n6k_fusion_crossing::frame::{FRAME_TYPES, OPS, PROTOCOL_VERSION};
use n6k_fusion_crossing::served::Served;
use n6k_fusion_crossing::Sent;
use n6k_fusion_provider_postgres::SqlDatabase;
use n6k_fusion_provider_python::{PyFunctionDatabase, scan_database};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict};
use tokio::sync::Mutex;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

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

/// `(schema, table, verb, filter or None, check or None)`.
type GrantTuple = (String, String, String, Option<String>, Option<String>);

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
    /// The limits are in bytes: for all clients together, and for each. `idle_timeout` is in seconds.
    #[new]
    fn new(memory_limit: usize, client_memory_limit: usize, idle_timeout: Option<f64>) -> Self {
        let memory = ServerMemory::new(memory_limit, client_memory_limit);
        Self {
            served: Arc::new(Served::within(memory, idle_timeout.map(Duration::from_secs_f64))),
            postgres: StdMutex::default(),
        }
    }

    /// `grants`: `GrantTuple`s; `None` for no grants, so everything is reachable.
    #[pyo3(signature = (name, database, grants = None))]
    fn add(&self, name: &str, database: &PyFunctionDatabase, grants: Option<Vec<GrantTuple>>) -> PyResult<()> {
        self.serve(name, Arc::clone(&database.inner) as Arc<dyn Database>, grants)
    }

    /// A database whose tables `scan(schema, table, columns, filters) -> pa.Table` computes; `insert`,
    /// `update`, `delete` and `merge` take committed writes, `None` for each it does not take.
    /// `tables` are `scan_database`'s.
    #[pyo3(signature = (name, tables, scan, insert = None, update = None, delete = None, merge = None, grants = None))]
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
    ) -> PyResult<()> {
        let database = scan_database(tables, scan, insert, update, delete, merge)?;
        self.serve(name, Arc::new(database), grants)
    }

    /// Connects now and opens every granted table; `params` are the Postgres `Connector`'s.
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
    fn serve(&self, name: &str, inner: Arc<dyn Database>, grants: Option<Vec<GrantTuple>>) -> PyResult<()> {
        let served: Arc<dyn Database> = match grants {
            None => inner,
            Some(grants) => Arc::new(Governed::new(inner, specs(grants)).map_err(PyValueError::new_err)?),
        };
        self.served.add(name, served).map_err(|e| PyValueError::new_err(e.to_string()))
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
