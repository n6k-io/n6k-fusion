use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use n6k_fusion_common::types::Type;
use n6k_fusion_provider_files::{FilesProvider, Settings, TableSpec};
use serde_yaml_ng::Value;
use url::Url;

use super::{Connection, Kind, Opened, Reading, Shared, Still};
use crate::config::fields::Fields;
use crate::config::perms::split_name;

pub const KIND: Kind = Kind { key: "files", known: "files, max_downtime", parse };

#[derive(Clone, Debug, PartialEq)]
pub struct Files {
    pub tables: Vec<TableSpec>,
    pub settings: Settings,
}

fn parse(
    reading: &Reading<'_>,
    _: &str,
    _: Option<&str>,
    value: Value,
    fields: &mut Fields,
) -> Result<Arc<dyn Connection>, String> {
    let of = fields.at("files");
    let tables = files_of(&of, Fields::new(&of, value)?, reading.base)?;
    let mut settings = reading.auth.clone();
    if reading.sandbox {
        settings.block_local_files = true;
        settings.env = Some(Default::default());
    }
    settings.block_networks = reading.block_networks();
    Ok(Arc::new(Files { tables, settings }))
}

#[async_trait]
impl Connection for Files {
    async fn open(&self, _: &str, _: Option<Shared>) -> Result<Opened, String> {
        let database = FilesProvider::open(self.settings.clone(), self.tables.clone()).await?;
        Ok(Opened { database: Arc::new(database), watch: Box::new(Still), outage: None })
    }

    fn of(self: Arc<Self>, source: &str, of: Option<&str>) -> Result<Arc<dyn Connection>, String> {
        match of {
            Some(_) => Err(format!("{source} is files, which are one catalog: name it as {source}")),
            None => Ok(self),
        }
    }

    fn unnoticed(&self) -> Option<&'static str> {
        Some("files are never down")
    }
}

fn files_of(at: &str, fields: Fields, base: &Path) -> Result<Vec<TableSpec>, String> {
    let files = fields.rest()?.into_iter().map(|(table, value)| {
        let (schema, name) = split_name(&table).map_err(|e| format!("{at}: {e}"))?;
        let at = format!("{at}.{table}");
        let mut spec = match value {
            Value::String(path) => TableSpec::new(schema, name, path),
            Value::Mapping(_) => {
                let mut fields = Fields::new(&at, value)?;
                let path = fields.required("path")?;
                let mut spec = TableSpec::new(schema, name, path);
                spec.sheet = fields.text("sheet")?;
                if let Some(columns) = fields.take("columns") {
                    spec.columns = columns_of(&fields.at("columns"), Fields::new(fields.at("columns"), columns)?)?;
                }
                fields.finish("path, sheet, columns")?;
                spec
            }
            _ => return Err(format!("{at} must be a path, or a mapping of path, sheet and columns")),
        };
        if !is_url(&spec.path) {
            spec.path = base.join(&spec.path).to_string_lossy().into_owned();
        }
        Ok(spec)
    });
    let files: Vec<_> = files.collect::<Result<_, _>>()?;
    if files.is_empty() { Err(format!("{at} has no tables")) } else { Ok(files) }
}

/// A Windows path such as `C:/data` is not one.
fn is_url(path: &str) -> bool {
    Url::parse(path).is_ok_and(|url| url.scheme().len() > 1)
}

fn columns_of(at: &str, fields: Fields) -> Result<Vec<(String, Type)>, String> {
    let columns = fields.rest()?.into_iter().map(|(column, of)| {
        let Value::String(of) = of else {
            return Err(format!("{at}.{column} must be a type, such as BIGINT"));
        };
        let of = of.parse().map_err(|e| format!("{at}.{column}: {e}"))?;
        Ok((column, of))
    });
    columns.collect()
}
