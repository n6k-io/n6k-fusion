use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use n6k_fusion_provider_duckdb::{DuckDb as Db, DuckDbDatabase, Settings as DuckDbSettings};
use serde_yaml_ng::Value;

use super::{Connection, Kind, Opened, Reading, Shared, Still};
use crate::config::fields::Fields;

pub const KIND: Kind = Kind { key: "duckdb", known: "duckdb", parse };

#[derive(Clone, Debug, PartialEq)]
pub struct DuckDb {
    pub settings: DuckDbSettings,
    /// One attached to it; `None` for the database itself.
    pub catalog: Option<String>,
}

fn parse(
    reading: &Reading<'_>,
    _: &str,
    _: Option<&str>,
    value: Value,
    fields: &mut Fields,
) -> Result<Arc<dyn Connection>, String> {
    let at = fields.at("duckdb");
    let mut settings = duckdb_of(&at, value, reading.base)?;
    if reading.sandbox {
        if settings.path.is_some() || settings.sql.is_some() {
            return Err(format!("{at}: path and sql are local files, which --sandbox refuses"));
        }
        settings.lockdown = true;
    }
    Ok(Arc::new(DuckDb { settings, catalog: None }))
}

async fn opened(settings: DuckDbSettings) -> Result<Arc<Db>, String> {
    tokio::task::spawn_blocking(move || Db::open(&settings)).await.map_err(|e| e.to_string())?
}

#[async_trait]
impl Connection for DuckDb {
    async fn open(&self, _: &str, shared: Option<Shared>) -> Result<Opened, String> {
        let db = match shared.and_then(|shared| shared.downcast::<Db>().ok()) {
            Some(db) => db,
            None => opened(self.settings.clone()).await?,
        };
        let database = DuckDbDatabase::open(db, self.catalog.clone()).await?;
        Ok(Opened { database: Arc::new(database), watch: Box::new(Still), outage: None })
    }

    async fn share(&self) -> Result<Option<Shared>, String> {
        Ok(Some(opened(self.settings.clone()).await?))
    }

    fn of(self: Arc<Self>, _: &str, of: Option<&str>) -> Result<Arc<dyn Connection>, String> {
        match of {
            Some(catalog) => {
                Ok(Arc::new(DuckDb { settings: self.settings.clone(), catalog: Some(catalog.to_owned()) }))
            }
            None => Ok(self),
        }
    }

    fn unnoticed(&self) -> Option<&'static str> {
        Some("this server holds it")
    }
}

/// A path alone, or a mapping of `path`, `read_only`, `sql` and `secrets`.
fn duckdb_of(at: &str, value: Value, base: &Path) -> Result<DuckDbSettings, String> {
    let beside = |path: String| Some(base.join(path));
    let mut fields = match value {
        Value::String(path) => return Ok(DuckDbSettings { path: beside(path), ..Default::default() }),
        value => Fields::new(at, value)?,
    };
    let read_only = match fields.take("read_only") {
        None => false,
        Some(Value::Bool(is)) => is,
        Some(_) => return Err(format!("{at}.read_only must be true or false")),
    };
    let mut settings = DuckDbSettings {
        path: fields.text("path")?.and_then(beside),
        read_only,
        sql: fields.text("sql")?.and_then(beside),
        secrets: Vec::new(),
        lockdown: false,
    };
    if let Some(secrets) = fields.take("secrets") {
        let at = fields.at("secrets");
        for (name, params) in Fields::new(&at, secrets)?.rest()? {
            let at = format!("{at}.{name}");
            let params = Fields::new(&at, params)?.rest()?.into_iter().map(|(key, value)| match value {
                Value::String(text) => Ok((key, text)),
                _ => Err(format!("{at}.{key} must be a string, in quotes if it looks like something else")),
            });
            settings.secrets.push((name, params.collect::<Result<_, _>>()?));
        }
    }
    fields.finish("path, read_only, sql, secrets")?;
    Ok(settings)
}
