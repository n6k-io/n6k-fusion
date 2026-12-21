use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use n6k_fusion_core::context::Context;
use n6k_fusion_core::database::{Database, Problems};
use n6k_fusion_core::datafusion_common::ScalarValue;
use n6k_fusion_core::grants::{GrantSpec, Include, VerbSpec};
use n6k_fusion_core::memory::ServerMemory;
use n6k_fusion_core::net::BlockNetworks;
use n6k_fusion_core::probe::{Failed, Found};
use n6k_fusion_core::types::Columns;
use n6k_fusion_crossing::QueuedFrame;
use n6k_fusion_crossing::connection::{self, Connection};
use n6k_fusion_crossing::error::LinkError;
use n6k_fusion_crossing::event::{Event, Events, Kind, Outcome};
use n6k_fusion_crossing::frame::{FRAME_TYPES, HELLO_TIMEOUT_MS, OPS, PENDING_INTERVAL_MS, PROTOCOL_VERSION};
use n6k_fusion_crossing::provided::{ProblemsByServedName, Provided};
use n6k_fusion_crossing::served::{Served, ServedDatabase};
use n6k_fusion_host_sql::{Local, Ran};
use n6k_fusion_provider_duckdb::{DuckDb, DuckDbDatabase, Settings as DuckDbSettings};
use n6k_fusion_provider_files::probe as files_probe;
use n6k_fusion_provider_files::{DropboxSettings, FilesDatabase, S3Settings, Settings, TableSpec};
use n6k_fusion_provider_n6k::probe as n6k_probe;
use n6k_fusion_provider_n6k::{Listener, N6kDatabase, Remote, WebSocket};
use n6k_fusion_provider_postgres::PostgresDatabase;
use n6k_fusion_provider_postgres::probe as postgres_probe;
use n6k_fusion_provider_python::{
    PyFunctionDatabase, PyLoaded, PyRows, PySchema, Session, scalar_to_python, scan_database,
};
use pyo3::exceptions::{PyNotImplementedError, PyPermissionError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyString};
use tokio::sync::Mutex;
use tokio::sync::mpsc::{Receiver, UnboundedReceiver, unbounded_channel};

/// A context value from the host: `str`, `int`, `float`, `bool` or `None`.
fn scalar_from_python(name: &str, value: &Bound<'_, PyAny>) -> PyResult<ScalarValue> {
    if value.is_none() {
        Ok(ScalarValue::Null)
    } else if let Ok(v) = value.cast::<PyBool>() {
        Ok(ScalarValue::Boolean(Some(v.is_true())))
    } else if value.is_instance_of::<PyInt>() {
        let fits = value.extract::<i64>();
        let fits = fits.map_err(|_| PyValueError::new_err(format!("context value {name:?} does not fit in 64 bits")));
        Ok(ScalarValue::Int64(Some(fits?)))
    } else if value.is_instance_of::<PyFloat>() {
        Ok(ScalarValue::Float64(Some(value.extract()?)))
    } else if value.is_instance_of::<PyString>() {
        Ok(ScalarValue::Utf8(Some(value.extract()?)))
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
fn checked(py: Python<'_>, work: impl Future<Output = Result<(), Failed>> + Send) -> Option<(String, String)> {
    let runtime = pyo3_async_runtimes::tokio::get_runtime();
    let failed = py.detach(|| runtime.block_on(work)).err();
    failed.map(|(kind, why)| (kind.as_str().to_owned(), why))
}

fn searched(
    py: Python<'_>,
    work: impl Future<Output = Result<Vec<(Found, String)>, Failed>> + Send,
) -> PyResult<Vec<(String, String)>> {
    let runtime = pyo3_async_runtimes::tokio::get_runtime();
    let found = py.detach(|| runtime.block_on(work)).map_err(|(_, why)| PyValueError::new_err(why))?;
    Ok(found.into_iter().map(|(kind, name)| (kind.as_str().to_owned(), name)).collect())
}

fn block_on_open<T: Send>(py: Python<'_>, work: impl Future<Output = Result<T, String>> + Send) -> PyResult<T> {
    let runtime = pyo3_async_runtimes::tokio::get_runtime();
    py.detach(|| runtime.block_on(work)).map_err(PyValueError::new_err)
}

#[pymethods]
impl PyDatabase {
    /// It as it is now, and what of it cannot be served: `(schema.name, why)`s.
    fn reopened(&self, py: Python<'_>) -> PyResult<(Self, Problems)> {
        let again = block_on_open(py, self.inner.reopened())?;
        let (inner, problems) = again.unwrap_or_else(|| (Arc::clone(&self.inner), Problems::new()));
        Ok((Self { inner }, problems))
    }

    /// One of `open_files`, with one table more.
    fn with_file(&self, py: Python<'_>, table: FileTable) -> PyResult<Self> {
        let files: Arc<dyn Any + Send + Sync> = Arc::clone(&self.inner) as _;
        let files = files.downcast::<FilesDatabase>().map_err(|_| PyValueError::new_err("not a database of files"))?;
        let table = table_spec(table)?;
        block_on_open(py, files.with_table(table)).map(Self::of)
    }

    /// Its tables, `(schema, name, is a view, [(column, SQL type)])`s, and its RPCs, `(schema, name, parameters)`s.
    fn described(&self) -> (Vec<DescribedTable>, Vec<DescribedRpc>) {
        let tables = self.inner.tables().into_iter().map(|table| {
            let columns = table.columns.iter().map(|c| (c.name.clone(), c.data_type.to_string()));
            let is_view = self.inner.view(&table.schema, &table.name).is_some();
            (table.schema, table.name, is_view, columns.collect())
        });
        let rpcs = self.inner.rpcs().into_iter();
        let rpcs = rpcs.map(|(schema, name, rpc)| (schema, name, rpc.params.iter().map(|p| p.name.clone()).collect()));
        (tables.collect(), rpcs.collect())
    }
}

fn specs(grants: Grants) -> Vec<GrantSpec> {
    let spec = |(on, verbs): (_, Vec<_>)| {
        let verbs = verbs.into_iter().map(|(verb, filter, check)| VerbSpec { verb, filter, check });
        GrantSpec { on, verbs: verbs.collect() }
    };
    grants.into_iter().map(spec).collect()
}

/// What servers serve of a provider. Each change is of all of them, or an error and of none.
#[pyclass(name = "Provided", frozen)]
struct PyProvided(Provided);

#[pymethods]
impl PyProvided {
    #[new]
    fn new(grants: Grants, passes: bool) -> Self {
        Self(Provided::new(specs(grants), passes))
    }

    /// What a server serves of this as `entry`, for other servers to serve.
    fn served_from(&self, entry: &PyEntry) -> Self {
        Self(self.0.served_from(&entry.0))
    }

    /// Its database, while a server serves it.
    fn database(&self, py: Python<'_>) -> Option<PyDatabase> {
        py.detach(|| self.0.database()).map(|inner| PyDatabase { inner })
    }

    /// Of one made by `served_from`: what that server serves; `None` once it does not.
    fn source(&self, py: Python<'_>) -> Option<PyDatabase> {
        py.detach(|| self.0.source()).map(|inner| PyDatabase { inner })
    }

    /// Why it can not be served.
    fn failure(&self, py: Python<'_>) -> Option<String> {
        py.detach(|| self.0.failure())
    }

    /// `database` with the views of this, and what of those does not fit it: `(schema.name, why)`s.
    fn viewed(&self, py: Python<'_>, database: &PyDatabase) -> PyResult<(PyDatabase, Problems)> {
        let viewed = py.detach(|| self.0.viewed(&database.inner));
        viewed.map(|(inner, problems)| (PyDatabase { inner }, problems)).map_err(PyValueError::new_err)
    }

    /// Opens `entry`, which `server` lists as `name`, with `database`. `False` if it has been removed.
    fn serve(
        &self,
        py: Python<'_>,
        server: &PyServer,
        name: &str,
        entry: &PyEntry,
        database: &PyDatabase,
    ) -> PyResult<bool> {
        let (served, entry, database) = (&server.served, &entry.0, Arc::clone(&database.inner));
        py.detach(|| self.0.serve(served, name, entry, database)).map_err(PyValueError::new_err)
    }

    /// Stops `server` serving this as `name`, and whatever serves that again. The server's id and the name of each.
    fn remove(&self, py: Python<'_>, server: &PyServer, name: &str) -> PyResult<Vec<(u64, String)>> {
        let served = &server.served;
        py.detach(|| self.0.remove(served, name)).map_err(|e| PyValueError::new_err(e.to_string()))
    }

    /// Refuses every client's statements on it with `why`, until it is replaced.
    fn fail(&self, py: Python<'_>, why: String) {
        py.detach(|| self.0.fail(why));
    }

    /// Serves `database` wherever this is served. What of it is then not served, by name.
    fn replace(&self, py: Python<'_>, database: &PyDatabase) -> PyResult<ProblemsByServedName> {
        py.detach(|| self.0.replace(&database.inner)).map_err(PyValueError::new_err)
    }

    #[pyo3(signature = (grants, database))]
    fn set_grants(
        &self,
        py: Python<'_>,
        grants: Grants,
        database: Option<&PyDatabase>,
    ) -> PyResult<ProblemsByServedName> {
        let (grants, database) = (specs(grants), database.map(|d| &d.inner));
        py.detach(|| self.0.set_grants(grants, database)).map_err(PyValueError::new_err)
    }

    /// With `grants` too, those of `added`, which `database` now has.
    #[pyo3(signature = (grants, database, added))]
    fn add_grants(&self, py: Python<'_>, grants: Grants, database: Option<&PyDatabase>, added: &str) -> PyResult<()> {
        let (grants, database) = (specs(grants), database.map(|d| &d.inner));
        py.detach(|| self.0.add_grants(grants, database, added)).map_err(PyValueError::new_err)
    }

    /// What is then not served, by name.
    #[pyo3(signature = (schema, name, grants, is_rpc_too, database, replaced))]
    #[allow(clippy::too_many_arguments)]
    fn replace_table(
        &self,
        py: Python<'_>,
        schema: &str,
        name: &str,
        grants: Option<Grants>,
        is_rpc_too: bool,
        database: Option<&PyDatabase>,
        replaced: Option<&str>,
    ) -> PyResult<ProblemsByServedName> {
        let (grants, database) = (grants.map(specs), database.map(|d| &d.inner));
        py.detach(|| self.0.replace_table((schema, name), grants, is_rpc_too, database, replaced))
            .map_err(PyValueError::new_err)
    }

    /// `view`: `(schema, name, SQL)`.
    #[pyo3(signature = (view, grants, database))]
    fn add_view(
        &self,
        py: Python<'_>,
        view: (String, String, String),
        grants: Option<Grants>,
        database: Option<&PyDatabase>,
    ) -> PyResult<()> {
        let (grants, database) = (grants.map(specs), database.map(|d| &d.inner));
        py.detach(|| self.0.add_view(view, grants, database)).map_err(PyValueError::new_err)
    }
}

/// Connects now; `params` are the Postgres `Connector`'s. `tables`: `(schema, table)`s, or `None` for all.
#[pyfunction]
#[pyo3(signature = (params, tables, block_networks))]
fn open_postgres(
    py: Python<'_>,
    params: HashMap<String, String>,
    tables: Option<Vec<(String, String)>>,
    block_networks: Vec<String>,
) -> PyResult<PyDatabase> {
    let block = BlockNetworks::parse(&block_networks).map_err(PyValueError::new_err)?;
    block_on_open(py, async move { PostgresDatabase::connect(params, tables, &block).await }).map(PyDatabase::of)
}

/// `(kind, why)` where it cannot be connected to, as `open_postgres` would.
#[pyfunction]
fn check_postgres(
    py: Python<'_>,
    params: HashMap<String, String>,
    block_networks: Vec<String>,
) -> PyResult<Option<(String, String)>> {
    let block = BlockNetworks::parse(&block_networks).map_err(PyValueError::new_err)?;
    Ok(checked(py, async move { postgres_probe::check(params, &block).await }))
}

/// `(kind, schema.name)` of each table and view whose name is `like`, whatever the user may read.
#[pyfunction]
#[pyo3(signature = (params, block_networks, like, limit, schema))]
fn search_postgres(
    py: Python<'_>,
    params: HashMap<String, String>,
    block_networks: Vec<String>,
    like: String,
    limit: usize,
    schema: Option<String>,
) -> PyResult<Vec<(String, String)>> {
    let block = BlockNetworks::parse(&block_networks).map_err(PyValueError::new_err)?;
    searched(py, async move { postgres_probe::search(params, &block, &like, limit, schema.as_deref()).await })
}

/// A DuckDB database, open in this process; each of its catalogs is opened on its own.
#[pyclass(name = "DuckDb", frozen)]
struct PyDuckDb(Arc<DuckDb>);

#[pymethods]
impl PyDuckDb {
    /// `secrets`: `(name, [(parameter, value)])`s.
    #[new]
    #[pyo3(signature = (path, read_only, sql, secrets, lockdown))]
    fn new(
        py: Python<'_>,
        path: Option<PathBuf>,
        read_only: bool,
        sql: Option<PathBuf>,
        secrets: Vec<(String, Vec<(String, String)>)>,
        lockdown: bool,
    ) -> PyResult<Self> {
        let settings = DuckDbSettings { path, read_only, sql, secrets, lockdown };
        py.detach(|| DuckDb::open(&settings)).map(Self).map_err(PyValueError::new_err)
    }

    /// `catalog`: one attached to it; `None` for the database itself.
    #[pyo3(signature = (catalog))]
    fn open(&self, py: Python<'_>, catalog: Option<String>) -> PyResult<PyDatabase> {
        block_on_open(py, DuckDbDatabase::open(Arc::clone(&self.0), catalog)).map(PyDatabase::of)
    }

    #[pyo3(signature = (catalog))]
    fn check(&self, py: Python<'_>, catalog: Option<String>) -> Option<(String, String)> {
        let failed = py.detach(|| self.0.check(catalog.as_deref())).err();
        failed.map(|(kind, why)| (kind.as_str().to_owned(), why))
    }

    #[pyo3(signature = (catalog, like, limit, schema))]
    fn search(
        &self,
        py: Python<'_>,
        catalog: Option<String>,
        like: String,
        limit: usize,
        schema: Option<String>,
    ) -> PyResult<Vec<(String, String)>> {
        let found = py.detach(|| self.0.search(catalog.as_deref(), &like, limit, schema.as_deref()));
        let found = found.map_err(|(_, why)| PyValueError::new_err(why))?;
        Ok(found.into_iter().map(|(kind, name)| (kind.as_str().to_owned(), name)).collect())
    }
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
    fn new(url: &str, token: &str, block_networks: Vec<String>) -> PyResult<Self> {
        let block = BlockNetworks::parse(&block_networks).map_err(PyValueError::new_err)?;
        let remote = Remote::new(WebSocket::new(url).map_err(PyValueError::new_err)?.blocking(block), token);
        let _runtime = pyo3_async_runtimes::tokio::get_runtime().enter();
        let listener = Arc::new(Listener::new(&remote));
        Ok(Self { remote, listener })
    }

    #[getter]
    fn id(&self) -> u64 {
        self.remote.id()
    }

    /// From now on `next_change` tells of it.
    fn open(&self, py: Python<'_>, catalog: &str) -> PyResult<PyDatabase> {
        let opened = block_on_open(py, async {
            self.listener.add(catalog).await.map_err(|e| e.to_string())?;
            N6kDatabase::open(&self.remote, catalog).await.map_err(|e| e.to_string())
        });
        opened.map(PyDatabase::of)
    }

    fn check(&self, py: Python<'_>, catalog: String) -> Option<(String, String)> {
        let remote = Arc::clone(&self.remote);
        checked(py, async move { n6k_probe::check(&remote, &catalog).await })
    }

    /// Waits for a catalog to change, and names it; `None` once this is closed.
    fn next_change(&self, py: Python<'_>) -> Option<String> {
        py.detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(self.listener.next()))
    }

    fn close(&self) {
        self.listener.close();
    }
}

/// `(schema, table, path, sheet, [(column, SQL type)])`.
type FileTable = (String, String, String, Option<String>, Vec<(String, String)>);

fn table_spec((schema, name, path, sheet, columns): FileTable) -> PyResult<TableSpec> {
    let columns = columns.into_iter().map(|(column, of)| {
        let of = of.parse().map_err(|e| PyValueError::new_err(format!("{schema}.{name}: column {column:?}: {e}")))?;
        Ok((column, of))
    });
    let columns = columns.collect::<PyResult<_>>()?;
    Ok(TableSpec { columns, sheet, ..TableSpec::new(schema, name, path) })
}

/// Each of `keys` that `given` has, in order; any other is refused.
fn settings_of<const N: usize>(
    of: &str,
    given: Option<HashMap<String, String>>,
    keys: [&str; N],
) -> PyResult<[Option<String>; N]> {
    let mut given = given.unwrap_or_default();
    let taken = keys.map(|key| given.remove(key));
    match given.keys().next() {
        Some(other) => Err(PyValueError::new_err(format!("{of}: {other:?} is not one of {}", keys.join(", ")))),
        None => Ok(taken),
    }
}

#[pyfunction]
#[pyo3(signature = (tables, s3, dropbox, block_local_files, block_networks, env))]
fn open_files(
    py: Python<'_>,
    tables: Vec<FileTable>,
    s3: Option<HashMap<String, String>>,
    dropbox: Option<HashMap<String, String>>,
    block_local_files: bool,
    block_networks: Vec<String>,
    env: Option<HashMap<String, String>>,
) -> PyResult<PyDatabase> {
    let tables = tables.into_iter().map(table_spec).collect::<PyResult<_>>()?;
    let settings = files_settings(s3, dropbox, block_local_files, block_networks, env)?;
    block_on_open(py, FilesDatabase::open(settings, tables)).map(PyDatabase::of)
}

/// `(kind, why)` where a file of one of `paths` cannot be reached, with `open_files`'s settings.
#[pyfunction]
#[pyo3(signature = (paths, s3, dropbox, block_local_files, block_networks, env))]
fn check_files(
    py: Python<'_>,
    paths: Vec<String>,
    s3: Option<HashMap<String, String>>,
    dropbox: Option<HashMap<String, String>>,
    block_local_files: bool,
    block_networks: Vec<String>,
    env: Option<HashMap<String, String>>,
) -> PyResult<Option<(String, String)>> {
    let settings = files_settings(s3, dropbox, block_local_files, block_networks, env)?;
    Ok(checked(py, async move { files_probe::check(&settings, &paths).await }))
}

/// `(kind, path from root)` of each file under `root`, and each folder they are in, whose path is `like`.
#[pyfunction]
#[pyo3(signature = (root, like, limit, s3, dropbox, block_local_files, block_networks, env))]
#[allow(clippy::too_many_arguments)]
fn search_files(
    py: Python<'_>,
    root: String,
    like: String,
    limit: usize,
    s3: Option<HashMap<String, String>>,
    dropbox: Option<HashMap<String, String>>,
    block_local_files: bool,
    block_networks: Vec<String>,
    env: Option<HashMap<String, String>>,
) -> PyResult<Vec<(String, String)>> {
    let settings = files_settings(s3, dropbox, block_local_files, block_networks, env)?;
    searched(py, async move { files_probe::search(&settings, &root, &like, limit).await })
}

fn files_settings(
    s3: Option<HashMap<String, String>>,
    dropbox: Option<HashMap<String, String>>,
    block_local_files: bool,
    block_networks: Vec<String>,
    env: Option<HashMap<String, String>>,
) -> PyResult<Settings> {
    let block_networks = BlockNetworks::parse(&block_networks).map_err(PyValueError::new_err)?;
    let keys = ["profile", "region", "endpoint", "access_key_id", "secret_access_key", "session_token"];
    let [profile, region, endpoint, access_key_id, secret_access_key, session_token] = settings_of("s3", s3, keys)?;
    let s3 = S3Settings { profile, region, endpoint, access_key_id, secret_access_key, session_token };
    let keys = ["app_key", "app_secret", "refresh_token", "access_token"];
    let [app_key, app_secret, refresh_token, access_token] = settings_of("dropbox", dropbox, keys)?;
    let dropbox = DropboxSettings { app_key, app_secret, refresh_token, access_token };
    Ok(Settings { s3, dropbox, block_local_files, block_networks, env })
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
) -> PyDatabase {
    PyDatabase::of(scan_database(tables, scan, insert, update, delete, merge))
}

/// The tables and RPCs there are in it, and those added to it later.
#[pyfunction]
fn open_functions(functions: &PyFunctionDatabase) -> PyDatabase {
    PyDatabase { inner: Arc::clone(&functions.inner) as _ }
}

/// What a `Server` lists under a name.
#[pyclass(name = "Entry", frozen)]
struct PyEntry(Arc<ServedDatabase>);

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

    #[getter]
    fn id(&self) -> u64 {
        self.served.id
    }

    /// Lists `name`, which is opening until a `Provided` is to `serve` what this gives, or `fail_opening` is called. `include`: conditions on a
    /// client's context, which must all hold for the database to be there.
    fn add(&self, name: &str, include: Vec<String>) -> PyResult<PyEntry> {
        let include = include.iter().map(|sql| Include::new(sql)).collect::<Result<_, _>>();
        let include = include.map_err(|e| PyValueError::new_err(format!("{name}: {e}")))?;
        self.served.add(name, include).map(PyEntry).map_err(|e| PyValueError::new_err(e.to_string()))
    }

    /// `why` is for clients to read. `False` if `entry` has been removed.
    fn fail_opening(&self, name: &str, entry: &PyEntry, why: String) -> bool {
        self.served.fail_opening(name, &entry.0, why)
    }

    fn lists(&self, name: &str) -> bool {
        self.served.entry(name).is_some()
    }

    /// A client was refused before it had a `Connection`.
    fn record_refused(&self, error: String) {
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
    outbound: Arc<Mutex<UnboundedReceiver<QueuedFrame>>>,
}

#[pymethods]
impl PyConnection {
    #[new]
    /// `context`: what the host knows of this client after its own auth. `text`: those of `mcp` and `jsonrpc` that
    /// the host answers. `session`: what its callbacks keep for it.
    fn new(server: &PyServer, context: &Bound<'_, PyDict>, text: Vec<String>, session: Py<PyDict>) -> PyResult<Self> {
        let (sender, receiver) = unbounded_channel();
        let runtime = pyo3_async_runtimes::tokio::get_runtime().handle().clone();
        let connection = Connection::new(Arc::clone(&server.served), context_from_python(context)?, runtime, sender);
        Ok(Self {
            inner: Some(connection.with_text_capabilities(text).with_kept(Arc::new(Session(session)))),
            outbound: Arc::new(Mutex::new(receiver)),
        })
    }

    /// `(frames to send, why to close the socket after sending them or None)`.
    fn receive<'py>(&mut self, py: Python<'py>, frame: &[u8]) -> PyResult<(Vec<Bound<'py, PyBytes>>, Option<String>)> {
        let connection = self.inner.as_mut().ok_or_else(|| PyValueError::new_err("connection is closed"))?;
        let (frames, close) = match connection.receive(frame) {
            Ok(frames) => (frames, None),
            Err((frames, error)) => (frames, Some(error.to_string())),
        };
        Ok((frames.iter().map(|f| PyBytes::new(py, f)).collect(), close))
    }

    /// Those of `text` the client offered, once it has said hello.
    fn granted_text_capabilities(&self) -> Vec<String> {
        self.inner.as_ref().map(|connection| connection.granted_text_capabilities().to_vec()).unwrap_or_default()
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

/// The host's context for a client.
fn context_from_python(context: &Bound<'_, PyDict>) -> PyResult<Context> {
    let mut values = BTreeMap::new();
    for (name, value) in context.iter() {
        let name: String = name.extract()?;
        let value = scalar_from_python(&name, &value)?;
        values.insert(name, value);
    }
    Ok(Arc::new(values))
}

fn py_rows(py: Python<'_>, rows: n6k_fusion_core::write::Rows) -> PyResult<Py<PyRows>> {
    let columns = Columns::try_from(rows.schema.as_ref()).map_err(|e| PyValueError::new_err(e.to_string()))?;
    Py::new(py, PyRows { columns, batches: rows.batches })
}

fn raised(error: LinkError) -> PyErr {
    match error.exception_type {
        "Permission" => PyPermissionError::new_err(error.message),
        "Not implemented" => PyNotImplementedError::new_err(error.message),
        _ => PyValueError::new_err(error.message),
    }
}

/// SQL from the host, run as a client with `context` would run it, in one transaction until `commit` or `rollback`.
#[pyclass(name = "Local", frozen)]
struct PyLocal(Arc<Local>);

#[pymethods]
impl PyLocal {
    #[new]
    /// `session`: what its callbacks keep for it.
    fn new(server: &PyServer, context: &Bound<'_, PyDict>, session: Py<PyDict>) -> PyResult<Self> {
        let runtime = pyo3_async_runtimes::tokio::get_runtime().handle().clone();
        let local = Local::new(Arc::clone(&server.served), context_from_python(context)?, runtime);
        Ok(Self(Arc::new(local.with_kept(Arc::new(Session(session))))))
    }

    /// Awaits the rows of a statement that writes nothing, as `Rows`.
    fn query<'py>(&self, py: Python<'py>, sql: String) -> PyResult<Bound<'py, PyAny>> {
        let local = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let rows = local.query(&sql).await.map_err(raised)?;
            Python::attach(|py| py_rows(py, rows))
        })
    }

    /// Awaits a list: `Rows` for a read, a count for a write, `None` for `BEGIN`, `COMMIT` and `ROLLBACK`.
    fn run<'py>(&self, py: Python<'py>, sql: String) -> PyResult<Bound<'py, PyAny>> {
        let local = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let script = local.run(&sql).await;
            if let Some(error) = script.error {
                return Err(raised(error));
            }
            Python::attach(|py| {
                let ran = script.ran.into_iter().map(|ran| -> PyResult<Py<PyAny>> {
                    Ok(match ran {
                        Ran::Rows(rows) => py_rows(py, rows)?.into_any(),
                        Ran::Written { count, .. } => count.into_pyobject(py)?.into_any().unbind(),
                        Ran::Began | Ran::Committed | Ran::RolledBack => py.None(),
                    })
                });
                ran.collect::<PyResult<Vec<_>>>()
            })
        })
    }

    /// Awaits how many rows a statement that writes wrote.
    fn execute<'py>(&self, py: Python<'py>, sql: String) -> PyResult<Bound<'py, PyAny>> {
        let local = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move { local.execute(&sql).await.map_err(raised) })
    }

    fn commit<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let local = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move { local.commit().await.map_err(raised) })
    }

    fn rollback<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let local = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            local.rollback().await;
            Ok(())
        })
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
    m.add_class::<PyProvided>()?;
    m.add_class::<PyDatabase>()?;
    m.add_class::<PyRemote>()?;
    m.add_class::<PyDuckDb>()?;
    m.add_class::<PyFunctionDatabase>()?;
    m.add_class::<PySchema>()?;
    m.add_class::<PyRows>()?;
    m.add_class::<PyLocal>()?;
    m.add_class::<PyLoaded>()?;
    m.add_class::<PyConnection>()?;
    m.add_function(wrap_pyfunction!(open_postgres, m)?)?;
    m.add_function(wrap_pyfunction!(open_files, m)?)?;
    m.add_function(wrap_pyfunction!(check_postgres, m)?)?;
    m.add_function(wrap_pyfunction!(search_postgres, m)?)?;
    m.add_function(wrap_pyfunction!(check_files, m)?)?;
    m.add_function(wrap_pyfunction!(search_files, m)?)?;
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
