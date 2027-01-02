use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use n6k_fusion_common::context::{Context, Include};
use n6k_fusion_common::memory::ServerMemory;
use n6k_fusion_common::net::BlockNetworks;
use n6k_fusion_common::probe::{Failed, Found};
use n6k_fusion_common::types::{ColumnError, Columns};
use n6k_fusion_crossing::QueuedFrame;
use n6k_fusion_crossing::connection::{self, Connection};
use n6k_fusion_crossing::frame::{FRAME_TYPES, HELLO_TIMEOUT_MS, OPS, PENDING_INTERVAL_MS, PROTOCOL_VERSION};
use n6k_fusion_host_sql::{Local, Planner, Ran, Rows};
use n6k_fusion_protocol::limits::{DatabaseLimits, Limit};
use n6k_fusion_protocol::provider::{GrantSpec, Problems, Provider, VerbSpec};
use n6k_fusion_provider_databricks::probe as databricks_probe;
use n6k_fusion_provider_databricks::{Auth, DatabricksProvider, Settings as DatabricksSettings, Workspace};
use n6k_fusion_provider_duckdb::{DuckDb, DuckDbProvider, Settings as DuckDbSettings};
use n6k_fusion_provider_files::probe as files_probe;
use n6k_fusion_provider_files::{DropboxSettings, FilesProvider, S3Settings, Settings, TableSpec};
use n6k_fusion_provider_mysql::MySqlProvider;
use n6k_fusion_provider_mysql::probe as mysql_probe;
use n6k_fusion_provider_n6k::probe as n6k_probe;
use n6k_fusion_provider_n6k::{Listener, N6kProvider, Remote, WebSocket};
use n6k_fusion_provider_narrowed::Narrowed;
use n6k_fusion_provider_postgres::PostgresProvider;
use n6k_fusion_provider_postgres::probe as postgres_probe;
use n6k_fusion_provider_python::{PyFunctionDatabase, PyLoaded, PyRows, PySchema, Session, scan_database, to_python};
use n6k_fusion_scan::Scanned;
use n6k_fusion_scan::grants::Include as Condition;
use n6k_fusion_serving::error::LinkError;
use n6k_fusion_serving::event::{Event, Events, Kind, Outcome};
use n6k_fusion_serving::limited::Limited;
use n6k_fusion_serving::places::Parallel;
use n6k_fusion_serving::served::{Served, ServedDatabase};
use n6k_fusion_serving::sql::SqlDialect;
use pyo3::exceptions::{PyNotImplementedError, PyPermissionError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyString};
use tokio::sync::mpsc::{Receiver, UnboundedReceiver, unbounded_channel};
use tokio::sync::{Mutex, OnceCell};

/// A context value from the host: `str`, `int`, `float`, `bool` or `None`.
fn value_from_python(name: &str, value: &Bound<'_, PyAny>) -> PyResult<rmpv::Value> {
    if value.is_none() {
        Ok(rmpv::Value::Nil)
    } else if let Ok(v) = value.cast::<PyBool>() {
        Ok(rmpv::Value::Boolean(v.is_true()))
    } else if value.is_instance_of::<PyInt>() {
        let fits = value.extract::<i64>();
        let fits = fits.map_err(|_| PyValueError::new_err(format!("context value {name:?} does not fit in 64 bits")));
        Ok(rmpv::Value::from(fits?))
    } else if value.is_instance_of::<PyFloat>() {
        Ok(rmpv::Value::F64(value.extract()?))
    } else if value.is_instance_of::<PyString>() {
        Ok(rmpv::Value::from(value.extract::<String>()?))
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
        context.set_item(name, to_python(py, value)?)?;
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

/// `(name, SQL type, nullable, comment, enum labels)`.
type DescribedColumn = (String, String, bool, Option<String>, Option<Vec<String>>);
/// `(columns, comment, primary key, unique keys)`.
type TableDetails = (Vec<DescribedColumn>, Option<String>, Vec<String>, Vec<Vec<String>>);
/// `([(parameter, SQL type, default)], comment)`.
type RpcDetails = (Vec<(String, String, Option<String>)>, Option<String>);
type DescribedTable = (String, String, TableDetails);
type DescribedRpc = (String, String, RpcDetails);

/// A provider, which holds its grants: nothing of it is granted until `set_grants`.
#[pyclass(name = "Provider", frozen)]
struct PyProvider {
    inner: Arc<dyn Provider>,
    /// Where it is files, which a table can be added to.
    files: Option<Arc<FilesProvider>>,
    /// Where it is of a `Source`, which can be granted in place of another.
    scanned: Option<Scanned>,
}

impl PyProvider {
    fn of(provider: impl Provider + 'static) -> Self {
        Self { inner: Arc::new(provider), files: None, scanned: None }
    }

    fn of_files(files: FilesProvider) -> Self {
        let files = Arc::new(files);
        Self { inner: Arc::clone(&files) as _, files: Some(files), scanned: None }
    }

    fn of_scanned(scanned: Scanned) -> Self {
        Self { inner: Arc::new(scanned.clone()), files: None, scanned: Some(scanned) }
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

fn specs(grants: Grants) -> Vec<GrantSpec> {
    let spec = |(on, verbs): (_, Vec<_>)| {
        let verbs = verbs.into_iter().map(|(verb, filter, check)| VerbSpec { verb, filter, check });
        GrantSpec { on, verbs: verbs.collect() }
    };
    grants.into_iter().map(spec).collect()
}

#[pymethods]
impl PyProvider {
    /// It as it is now, with its grants, and what of them no longer fits: `(schema.name, why)`s.
    fn reopened(&self, py: Python<'_>) -> PyResult<(Self, Problems)> {
        if let Some(files) = self.files.clone() {
            let (now, problems) = block_on_open(py, async move { files.refreshed().await.map_err(|e| e.message) })?;
            return Ok((Self::of_files(now), problems));
        }
        let inner = Arc::clone(&self.inner);
        let again = block_on_open(py, async move { inner.reopened().await.map_err(|e| e.message) })?;
        let Some((inner, problems)) = again else {
            let same = Self { inner: Arc::clone(&self.inner), files: None, scanned: self.scanned.clone() };
            return Ok((same, Problems::new()));
        };
        Ok((Self { inner, files: None, scanned: None }, problems))
    }

    /// Of `open_files`: with one table more, and the grants of this.
    fn with_file(&self, py: Python<'_>, table: FileTable) -> PyResult<Self> {
        let files = self.files.as_ref().ok_or_else(|| PyValueError::new_err("not a provider of files"))?;
        let table = table_spec(table)?;
        block_on_open(py, files.with_table(table)).map(Self::of_files)
    }

    /// Replaces its grants; what of them does not fit, `(schema.name, why)`s. `before`: what this is served in place of,
    /// whose tables clients know.
    #[pyo3(signature = (grants, before = None))]
    fn set_grants(&self, py: Python<'_>, grants: Grants, before: Option<&PyProvider>) -> PyResult<Problems> {
        let grants = specs(grants);
        if let (Some(scanned), Some(before)) = (&self.scanned, before) {
            return Ok(scanned.set_grants_after(grants, &before.inner.tables()));
        }
        let inner = Arc::clone(&self.inner);
        block_on_open(py, async move { inner.set_grants(grants).await.map_err(|e| e.message) })
    }

    /// It, its statements held to what `limiter` is for databases.
    fn limited(&self, limiter: &PyLimiter) -> Self {
        let (of, limits) = (Arc::clone(&self.inner), Arc::clone(&limiter.database));
        Self { inner: Arc::new(Limited { of, limits }), files: None, scanned: None }
    }

    /// What is granted of it that cannot be served, as `schema.name`.
    fn unservable(&self) -> Vec<String> {
        self.inner.unservable().into_iter().map(|of| format!("{}.{}", of.schema, of.name)).collect()
    }

    /// What is granted of it: its tables and its RPCs.
    fn described(&self) -> (Vec<DescribedTable>, Vec<DescribedRpc>) {
        let tables = self.inner.tables().into_iter().map(|mut table| {
            let columns = Columns::of_table(&table.columns);
            let columns = columns.iter().map(|c| {
                let nullable = c.nullable && !table.primary_keys.contains(&c.name);
                let labels = Some(c.data_type.labels()).filter(|labels| !labels.is_empty());
                (c.name.clone(), c.data_type.to_string(), nullable, table.column_comments.remove(&c.name), labels)
            });
            let columns = columns.collect();
            (table.schema, table.name, (columns, table.comment, table.primary_keys, table.unique_keys))
        });
        let rpcs = self.inner.rpcs().into_iter().map(|rpc| {
            let params = rpc.params.into_iter().map(|p| (p.name, p.type_name, p.default));
            (rpc.schema, rpc.name, (params.collect(), rpc.comment))
        });
        (tables.collect(), rpcs.collect())
    }
}

/// What a provider serves, under grants of its own, for another server to serve.
#[pyclass(name = "Served", frozen)]
struct PyServedAgain(Arc<Narrowed>);

#[pymethods]
impl PyServedAgain {
    #[new]
    fn new(source: &PyProvider) -> Self {
        Self(Arc::new(Narrowed::new(Arc::clone(&source.inner))))
    }

    /// Over `source` from now on, under its grants; what of them no longer fits.
    fn serve(&self, source: &PyProvider) -> Problems {
        self.0.serve(Arc::clone(&source.inner))
    }

    fn provider(&self) -> PyProvider {
        PyProvider { inner: Arc::clone(&self.0) as _, files: None, scanned: None }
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
) -> PyResult<PyProvider> {
    let block = BlockNetworks::parse(&block_networks).map_err(PyValueError::new_err)?;
    block_on_open(py, async move { PostgresProvider::connect(params, tables, &block).await }).map(PyProvider::of)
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

/// Connects now. `tables`: `(database, table)`s, or `None` for all.
#[pyfunction]
#[pyo3(signature = (url, tables, block_networks))]
fn open_mysql(
    py: Python<'_>,
    url: String,
    tables: Option<Vec<(String, String)>>,
    block_networks: Vec<String>,
) -> PyResult<PyProvider> {
    let block = BlockNetworks::parse(&block_networks).map_err(PyValueError::new_err)?;
    block_on_open(py, async move { MySqlProvider::connect(&url, tables, &block).await }).map(PyProvider::of)
}

/// `(kind, why)` where it cannot be connected to, as `open_mysql` would.
#[pyfunction]
fn check_mysql(py: Python<'_>, url: String, block_networks: Vec<String>) -> PyResult<Option<(String, String)>> {
    let block = BlockNetworks::parse(&block_networks).map_err(PyValueError::new_err)?;
    Ok(checked(py, async move { mysql_probe::check(&url, &block).await }))
}

/// `(kind, database.name)` of each table and view the user may see whose name is `like`.
#[pyfunction]
#[pyo3(signature = (url, block_networks, like, limit, schema))]
fn search_mysql(
    py: Python<'_>,
    url: String,
    block_networks: Vec<String>,
    like: String,
    limit: usize,
    schema: Option<String>,
) -> PyResult<Vec<(String, String)>> {
    let block = BlockNetworks::parse(&block_networks).map_err(PyValueError::new_err)?;
    searched(py, async move { mysql_probe::search(&url, &block, &like, limit, schema.as_deref()).await })
}

/// A Databricks workspace, and one login to it. It is connected to when something is opened.
#[pyclass(name = "Workspace", frozen)]
struct PyWorkspace {
    settings: DatabricksSettings,
    workspace: OnceCell<Arc<Workspace>>,
}

#[pymethods]
impl PyWorkspace {
    #[new]
    #[pyo3(signature = (url, warehouse, token, client_id, client_secret, refresh_token, block_networks))]
    fn new(
        url: String,
        warehouse: String,
        token: Option<String>,
        client_id: Option<String>,
        client_secret: Option<String>,
        refresh_token: Option<String>,
        block_networks: Vec<String>,
    ) -> PyResult<Self> {
        let auth = match (token, client_id, client_secret, refresh_token) {
            (Some(token), None, None, None) => Auth::Token(token),
            (None, Some(client_id), client_secret, Some(refresh_token)) => {
                Auth::Refresh { client_id, client_secret, refresh_token }
            }
            _ => return Err(PyValueError::new_err("give either token, or client_id and refresh_token")),
        };
        let block_networks = BlockNetworks::parse(&block_networks).map_err(PyValueError::new_err)?;
        let settings = DatabricksSettings { url, warehouse, auth, block_networks };
        Ok(Self { settings, workspace: OnceCell::new() })
    }

    fn open(&self, py: Python<'_>, catalog: &str) -> PyResult<PyProvider> {
        let opened = block_on_open(py, async {
            let workspace = self.workspace.get_or_try_init(|| Workspace::open(self.settings.clone())).await?;
            DatabricksProvider::open(Arc::clone(workspace), catalog).await
        });
        opened.map(PyProvider::of)
    }

    fn check(&self, py: Python<'_>) -> Option<(String, String)> {
        checked(py, databricks_probe::check(&self.settings, &self.workspace))
    }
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
    fn open(&self, py: Python<'_>, catalog: Option<String>) -> PyResult<PyProvider> {
        block_on_open(py, DuckDbProvider::open(Arc::clone(&self.0), catalog)).map(PyProvider::of)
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
    fn open(&self, py: Python<'_>, catalog: &str) -> PyResult<PyProvider> {
        let opened = block_on_open(py, async {
            self.listener.add(catalog).await.map_err(|e| e.to_string())?;
            N6kProvider::open(&self.remote, catalog).await.map_err(|e| e.to_string())
        });
        opened.map(PyProvider::of)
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
        self.remote.close();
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
) -> PyResult<PyProvider> {
    let tables = tables.into_iter().map(table_spec).collect::<PyResult<_>>()?;
    let settings = files_settings(s3, dropbox, block_local_files, block_networks, env)?;
    block_on_open(py, FilesProvider::open(settings, tables)).map(PyProvider::of_files)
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
) -> PyProvider {
    PyProvider::of_scanned(Scanned::new(Arc::new(scan_database(tables, scan, insert, update, delete, merge))))
}

/// The tables and RPCs there are in it, and those added to it later.
#[pyfunction]
fn open_functions(functions: &PyFunctionDatabase) -> PyProvider {
    PyProvider::of_scanned(Scanned::new(Arc::clone(&functions.inner) as _))
}

/// Of the database `name`: conditions on a client's context.
fn conditions(name: &str, include: &[String]) -> PyResult<Vec<Box<dyn Include>>> {
    let include = include.iter().map(|sql| Condition::new(sql).map(|of| Box::new(of) as Box<dyn Include>));
    include.collect::<Result<_, _>>().map_err(|e| PyValueError::new_err(format!("{name}: {e}")))
}

/// What a `Server` lists under a name.
#[pyclass(name = "Entry", frozen)]
struct PyEntry(Arc<ServedDatabase>);

/// What servers share, in bytes, and what each connection of theirs may use.
#[pyclass(name = "Limiter", frozen)]
struct PyLimiter {
    memory: Arc<ServerMemory>,
    query_cores: Option<NonZeroUsize>,
    query_time: Option<Duration>,
    /// Of the servers given it, and of the databases, together.
    database: Arc<DatabaseLimits>,
    client_parallel: Option<NonZeroUsize>,
}

#[pymethods]
impl PyLimiter {
    #[new]
    #[pyo3(signature = (memory, client_memory, query_cores, query_time, parallel, client_parallel, queue_time))]
    fn new(
        memory: Option<usize>,
        client_memory: Option<usize>,
        query_cores: Option<NonZeroUsize>,
        query_time: Option<f64>,
        parallel: Option<NonZeroUsize>,
        client_parallel: Option<NonZeroUsize>,
        queue_time: f64,
    ) -> Self {
        let memory = ServerMemory::new(memory.unwrap_or(usize::MAX), client_memory.unwrap_or(usize::MAX));
        let query_time = query_time.map(Duration::from_secs_f64);
        let (places, queue_time) = (parallel.map(Limit::new), Duration::from_secs_f64(queue_time));
        let database = Arc::new(DatabaseLimits { places, queue_time, query_time });
        Self { memory: Arc::new(memory), query_cores, query_time, database, client_parallel }
    }

    #[getter]
    fn memory_used(&self) -> usize {
        self.memory.used()
    }
}

#[pyclass(name = "Server", weakref)]
struct PyServer {
    served: Arc<Served>,
    events: Option<Arc<Mutex<Receiver<Event>>>>,
}

#[pymethods]
impl PyServer {
    /// The limits are in bytes: for all clients together, and for each. `idle_timeout` is in seconds. With `events`,
    /// `next_event` is to be awaited over and over.
    #[new]
    #[pyo3(signature = (memory_limit, client_memory_limit, idle_timeout, events, limiter))]
    fn new(
        memory_limit: Option<usize>,
        client_memory_limit: Option<usize>,
        idle_timeout: Option<f64>,
        events: bool,
        limiter: Option<PyRef<'_, PyLimiter>>,
    ) -> Self {
        let memory = ServerMemory::new(memory_limit.unwrap_or(usize::MAX), client_memory_limit.unwrap_or(usize::MAX));
        let memory = match &limiter {
            Some(of) => memory.sharing(Arc::clone(&of.memory)),
            None => memory,
        };
        let (events, receiver) = if events {
            let (events, receiver) = Events::new();
            (events, Some(Arc::new(Mutex::new(receiver))))
        } else {
            (Events::default(), None)
        };
        let mut served = Served::within(memory, idle_timeout.map(Duration::from_secs_f64), events);
        if let Some(of) = limiter {
            let parallel = Parallel {
                of_servers: of.database.places.clone(),
                of_client: of.client_parallel,
                queue_time: of.database.queue_time,
            };
            served = served.with_query_cores(of.query_cores).with_query_time(of.query_time).with_parallel(parallel);
        }
        Self { served: Arc::new(served), events: receiver }
    }

    #[getter]
    fn id(&self) -> u64 {
        self.served.id
    }

    /// Lists `name`, which is opening until a `Provided` is to `serve` what this gives, or `fail_opening` is called. `include`: conditions on a
    /// client's context, which must all hold for the database to be there.
    fn add(&self, name: &str, include: Vec<String>) -> PyResult<PyEntry> {
        let include = conditions(name, &include)?;
        self.served.add(name, include).map(PyEntry).map_err(|e| PyValueError::new_err(e.to_string()))
    }

    /// `why` is for clients to read. `False` if `entry` has been removed.
    fn fail_opening(&self, name: &str, entry: &PyEntry, why: String) -> bool {
        self.served.fail_opening(name, &entry.0, why)
    }

    /// Serves `provider` as `entry`, which this lists as `name`. `False` if it has been removed.
    fn serve(&self, name: &str, entry: &PyEntry, provider: &PyProvider) -> bool {
        self.served.finish_opening(name, &entry.0, Arc::clone(&provider.inner))
    }

    /// Serves `provider` as `name` in place of what it does, and tells attached clients.
    fn replace(&self, name: &str, provider: &PyProvider) -> PyResult<()> {
        self.served.replace(name, Arc::clone(&provider.inner)).map_err(|e| PyValueError::new_err(e.to_string()))
    }

    /// As `replace`, but for the clients `include` holds for, as in `add`.
    fn replace_with_include(&self, name: &str, provider: &PyProvider, include: Vec<String>) -> PyResult<()> {
        let include = conditions(name, &include)?;
        let replaced = self.served.replace_with_include(name, Arc::clone(&provider.inner), include);
        replaced.map_err(|e| PyValueError::new_err(e.to_string()))
    }

    /// Raises if `add` would, for an `include` that is no condition.
    #[staticmethod]
    fn check_include(name: &str, include: Vec<String>) -> PyResult<()> {
        conditions(name, &include).map(drop)
    }

    /// Refuses every client's statements on `name` with `why`, until it is replaced.
    fn fail(&self, name: &str, why: String) -> PyResult<()> {
        self.served.fail(name, why).map_err(|e| PyValueError::new_err(e.to_string()))
    }

    fn remove(&self, name: &str) -> PyResult<()> {
        self.served.remove(name).map_err(|e| PyValueError::new_err(e.to_string()))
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
        let connection = connection.with_text_capabilities(text).with_sql(Arc::new(Planner));
        Ok(Self {
            inner: Some(connection.with_kept(Arc::new(Session(session)))),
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
        let value = value_from_python(&name, &value)?;
        values.insert(name, value);
    }
    Ok(Arc::new(values))
}

fn py_rows(py: Python<'_>, rows: Rows) -> PyResult<Py<PyRows>> {
    let wrong = |e: ColumnError| PyValueError::new_err(e.to_string());
    let columns = Columns::try_from(rows.schema.as_ref()).map_err(wrong)?;
    let batches = rows.batches.iter().map(|batch| columns.fit(batch)).collect::<Result<_, _>>().map_err(wrong)?;
    Py::new(py, PyRows { columns, batches })
}

fn py_ran(py: Python<'_>, ran: Ran) -> PyResult<Py<PyAny>> {
    Ok(match ran {
        Ran::Rows(rows) => py_rows(py, rows)?.into_any(),
        Ran::Written { count, .. } => count.into_pyobject(py)?.into_any().unbind(),
        Ran::Began | Ran::Committed | Ran::RolledBack => py.None(),
    })
}

pyo3::import_exception!(n6k_fusion._errors, InternalError);
pyo3::import_exception!(n6k_fusion._errors, LimitReached);
pyo3::import_exception!(n6k_fusion._errors, OutOfMemory);
pyo3::import_exception!(n6k_fusion._errors, Unavailable);

fn raised(error: LinkError) -> PyErr {
    match error.exception_type {
        _ if error.is_bug => InternalError::new_err(error.message),
        _ if error.is_limit => LimitReached::new_err(error.message),
        "IO" => Unavailable::new_err(error.message),
        "Out of Memory" => OutOfMemory::new_err(error.message),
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
    fn new(server: &PyServer, context: &Bound<'_, PyDict>, session: Py<PyDict>, autocommit: bool) -> PyResult<Self> {
        let runtime = pyo3_async_runtimes::tokio::get_runtime().handle().clone();
        let local = Local::new(Arc::clone(&server.served), context_from_python(context)?, runtime);
        let local = local.with_kept(Arc::new(Session(session)));
        Ok(Self(Arc::new(if autocommit { local.with_autocommit() } else { local })))
    }

    /// Awaits the rows of a statement that writes nothing, as `Rows`.
    fn query<'py>(&self, py: Python<'py>, sql: String, dialect: &str) -> PyResult<Bound<'py, PyAny>> {
        let local = Arc::clone(&self.0);
        let dialect: SqlDialect = dialect.parse().map_err(raised)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let rows = local.query(&sql, dialect).await.map_err(raised)?;
            Python::attach(|py| py_rows(py, rows))
        })
    }

    /// Awaits a list: `Rows` for a read, a count for a write, `None` for `BEGIN`, `COMMIT` and `ROLLBACK`.
    fn run<'py>(&self, py: Python<'py>, sql: String, dialect: &str) -> PyResult<Bound<'py, PyAny>> {
        let local = Arc::clone(&self.0);
        let dialect: SqlDialect = dialect.parse().map_err(raised)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let script = local.run(&sql, dialect).await;
            if let Some(error) = script.error {
                return Err(raised(error));
            }
            Python::attach(|py| script.ran.into_iter().map(|ran| py_ran(py, ran)).collect::<PyResult<Vec<_>>>())
        })
    }

    /// Awaits the plan of a statement, as `run_plan` takes it.
    fn compile<'py>(&self, py: Python<'py>, sql: String, dialect: &str) -> PyResult<Bound<'py, PyAny>> {
        let local = Arc::clone(&self.0);
        let dialect: SqlDialect = dialect.parse().map_err(raised)?;
        pyo3_async_runtimes::tokio::future_into_py(
            py,
            async move { local.compile(&sql, dialect).await.map_err(raised) },
        )
    }

    /// Awaits what `run` gives, of a plan as a client sends it.
    fn run_plan<'py>(&self, py: Python<'py>, plan: String) -> PyResult<Bound<'py, PyAny>> {
        let local = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let ran = local.run_plan(&plan).await.map_err(raised)?;
            Python::attach(|py| Ok(vec![py_ran(py, ran)?]))
        })
    }

    /// Awaits how many rows a statement that writes wrote.
    fn execute<'py>(&self, py: Python<'py>, sql: String, dialect: &str) -> PyResult<Bound<'py, PyAny>> {
        let local = Arc::clone(&self.0);
        let dialect: SqlDialect = dialect.parse().map_err(raised)?;
        pyo3_async_runtimes::tokio::future_into_py(
            py,
            async move { local.execute(&sql, dialect).await.map_err(raised) },
        )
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
    m.add_class::<PyLimiter>()?;
    m.add_class::<PyEntry>()?;
    m.add_class::<PyProvider>()?;
    m.add_class::<PyServedAgain>()?;
    m.add_class::<PyRemote>()?;
    m.add_class::<PyWorkspace>()?;
    m.add_class::<PyDuckDb>()?;
    m.add_class::<PyFunctionDatabase>()?;
    m.add_class::<PySchema>()?;
    m.add_class::<PyRows>()?;
    m.add_class::<PyLocal>()?;
    m.add_class::<PyLoaded>()?;
    m.add_class::<PyConnection>()?;
    m.add_function(wrap_pyfunction!(open_postgres, m)?)?;
    m.add_function(wrap_pyfunction!(open_mysql, m)?)?;
    m.add_function(wrap_pyfunction!(check_mysql, m)?)?;
    m.add_function(wrap_pyfunction!(search_mysql, m)?)?;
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
