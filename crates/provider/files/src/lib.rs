//! A database whose tables are files, only read.

mod dropbox;
mod guard;
mod http;
mod origin;
pub mod probe;
mod read;
mod remote;
mod table;
mod xlsx;

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::error::Result;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::logical_expr::Expr;
use datafusion::prelude::SessionConfig;
use n6k_fusion_common::types::Type;
use n6k_fusion_protocol::limits::DatabaseLimits;
use n6k_fusion_protocol::provider::{
    self, Commits, Context, Error, GrantSpec, Problems, Provider, RpcSignature, Supported, Supports, Table as Served,
    Unbound, Unservable,
};
use n6k_fusion_scan::{Scanned, ScannedRows, Source, SourceTable};

use crate::origin::Origins;
pub use crate::origin::{DropboxSettings, S3Settings, Settings};
use crate::table::Table;

#[derive(Clone, Debug, PartialEq)]
pub struct TableSpec {
    pub schema: String,
    pub name: String,
    /// A file, a directory, or a directory's files by a glob.
    pub path: String,
    /// Of an xlsx file; without, its first.
    pub sheet: Option<String>,
    /// Columns served as another type than their files hold.
    pub columns: Vec<(String, Type)>,
}

impl TableSpec {
    pub fn new(schema: impl Into<String>, name: impl Into<String>, path: impl Into<String>) -> Self {
        Self { schema: schema.into(), name: name.into(), path: path.into(), sheet: None, columns: Vec::new() }
    }
}

/// The tables of files, as a source.
pub struct Files {
    settings: Settings,
    asked: Vec<TableSpec>,
    origins: Origins,
    tables: Vec<Arc<Table>>,
    unservable: Vec<Unservable>,
}

impl Files {
    async fn open_reporting_problems(settings: Settings, asked: Vec<TableSpec>) -> Result<(Self, Problems), String> {
        let (origins, unreached) = Origins::new(&settings, &asked);
        let state = session(&origins).map_err(|e| e.to_string())?;
        let mut tables = Vec::new();
        let mut problems = Problems::new();
        let mut unservable = Vec::new();
        for (at, spec) in asked.iter().enumerate() {
            let opened = match unreached.iter().find(|(of, _)| *of == at) {
                Some((_, why)) => Err(format!("{}: {why}", spec.path)),
                None => Table::open(&state, spec).await,
            };
            match opened {
                Ok(table) => tables.push(Arc::new(table)),
                Err(why) => {
                    problems.push((format!("{}.{}", spec.schema, spec.name), why.clone()));
                    let (schema, name) = (spec.schema.clone(), spec.name.clone());
                    let told = "its files cannot be read".to_owned();
                    unservable.push(Unservable { schema, name, is_rpc: false, why, told });
                }
            }
        }
        Ok((Self { settings, asked, origins, tables, unservable }, problems))
    }
}

#[async_trait]
impl Source for Files {
    fn tables(&self) -> Vec<SourceTable> {
        self.tables.iter().map(|table| table.info.clone()).collect()
    }

    fn unservable(&self) -> Vec<Unservable> {
        self.unservable.clone()
    }

    async fn scan(
        &self,
        schema: &str,
        table: &str,
        columns: &[String],
        filters: &[Expr],
        visible: Option<&Expr>,
    ) -> Result<ScannedRows, Error> {
        let found = self.tables.iter().find(|of| of.info.schema == schema && of.info.name == table);
        let found = found.ok_or_else(|| Error::refused(format!("the table {:?}", [schema, table])))?;
        let state = session(&self.origins).map_err(|e| Error::new(provider::ErrorKind::Internal, e.to_string()))?;
        read::read(&state, found, columns, filters, visible).await
    }
}

/// Tables whose rows are files, only read: nothing of them is granted until `set_grants`.
pub struct FilesProvider {
    files: Arc<Files>,
    served: Scanned,
    /// As they were given, for it once it is opened again.
    specs: Arc<Mutex<Vec<GrantSpec>>>,
}

impl FilesProvider {
    pub async fn open(settings: Settings, asked: Vec<TableSpec>) -> Result<Self, String> {
        let (opened, problems) = Self::open_reporting_problems(settings, asked).await?;
        problems.into_iter().next().map_or(Ok(opened), |(name, why)| Err(format!("{name}: {why}")))
    }

    async fn open_reporting_problems(settings: Settings, asked: Vec<TableSpec>) -> Result<(Self, Problems), String> {
        let (files, problems) = Files::open_reporting_problems(settings, asked).await?;
        let files = Arc::new(files);
        let served = Scanned::new(Arc::clone(&files) as _);
        Ok((Self { files, served, specs: Arc::default() }, problems))
    }

    /// It with one table more, under the grants it has.
    /// Its files as they are now, with its grants, and what of them no longer fits.
    pub async fn refreshed(&self) -> Result<(Self, Problems), Error> {
        let (settings, asked) = (self.files.settings.clone(), self.files.asked.clone());
        let opened = Self::open_reporting_problems(settings, asked).await;
        let (now, mut problems) = opened.map_err(|why| Error::new(provider::ErrorKind::Other, why))?;
        let specs = self.specs.lock().expect("specs lock poisoned").clone();
        *now.specs.lock().expect("specs lock poisoned") = specs.clone();
        for problem in now.served.set_grants_after(specs, &self.tables()) {
            if !problems.iter().any(|(name, _)| *name == problem.0) {
                problems.push(problem);
            }
        }
        Ok((now, problems))
    }

    pub async fn with_table(&self, table: TableSpec) -> Result<Self, String> {
        let asked = &self.files.asked;
        if asked.iter().any(|asked| (&asked.schema, &asked.name) == (&table.schema, &table.name)) {
            return Err(format!("{}.{} is already served", table.schema, table.name));
        }
        let mut asked = asked.clone();
        asked.push(table);
        let (origins, unreached) = Origins::new(&self.files.settings, &asked);
        let added = asked.last().expect("it was pushed");
        if let Some((_, why)) = unreached.iter().find(|(at, _)| *at == asked.len() - 1) {
            return Err(format!("{}.{}: {}: {why}", added.schema, added.name, added.path));
        }
        let table = Table::open(&session(&origins).map_err(|e| e.to_string())?, added).await;
        let table = table.map_err(|why| format!("{}.{}: {why}", added.schema, added.name))?;
        let mut tables = self.files.tables.clone();
        tables.push(Arc::new(table));
        let (settings, unservable) = (self.files.settings.clone(), self.files.unservable.clone());
        let files = Arc::new(Files { settings, asked, origins, tables, unservable });
        let now = Self { served: Scanned::new(Arc::clone(&files) as _), files, specs: Arc::default() };
        let specs = self.specs.lock().expect("specs lock poisoned").clone();
        now.set_grants(specs).await.map_err(|e| e.to_string())?;
        Ok(now)
    }
}

#[async_trait]
impl Provider for FilesProvider {
    fn tables(&self) -> Vec<Served> {
        self.served.tables()
    }

    fn unservable(&self) -> Vec<Unservable> {
        self.served.unservable()
    }

    async fn set_grants(&self, grants: Vec<GrantSpec>) -> Result<Problems, Error> {
        *self.specs.lock().expect("specs lock poisoned") = grants.clone();
        self.served.set_grants(grants).await
    }

    fn rpcs(&self) -> Vec<RpcSignature> {
        Vec::new()
    }

    async fn supports(&self, asked: &Supports) -> Supported {
        self.served.supports(asked).await
    }

    fn commits(&self) -> Commits {
        Commits::Alone
    }

    fn limits(&self) -> Vec<Arc<DatabaseLimits>> {
        Vec::new()
    }

    fn bind(&self, context: &Context) -> Result<Option<Arc<dyn Provider>>, Unbound> {
        self.served.bind(context)
    }

    /// Its files as they are now.
    async fn reopened(&self) -> Result<Option<(Arc<dyn Provider>, Problems)>, Error> {
        let (now, problems) = self.refreshed().await?;
        Ok(Some((Arc::new(now), problems)))
    }

    async fn begin(&self, single_read: bool) -> Result<Box<dyn provider::Transaction>, Error> {
        self.served.begin(single_read).await
    }
}

/// What the Parquet reader decodes is not counted in the client's memory, so a scan reads one file at a time.
/// Statistics would open every file, a hidden partition's too.
pub(crate) fn session(origins: &Origins) -> Result<SessionState> {
    let config = SessionConfig::new().with_target_partitions(1).with_collect_statistics(false);
    let runtime = n6k_fusion_scan::runtime()?;
    origins.register(&runtime);
    Ok(SessionStateBuilder::new().with_config(config).with_runtime_env(runtime).build())
}
