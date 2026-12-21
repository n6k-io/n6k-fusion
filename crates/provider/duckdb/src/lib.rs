//! A DuckDB database, held by this process: each of its catalogs is served on its own.

mod catalog;
mod probe;
mod sql;
mod transaction;
mod types;
mod write;

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use duckdb::{AccessMode, Config, Connection};

pub use crate::catalog::DuckDbDatabase;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Settings {
    /// `None` for one in memory.
    pub path: Option<PathBuf>,
    pub read_only: bool,
    /// Run once it is open, after its secrets are made.
    pub sql: Option<PathBuf>,
    /// Each by its name: its parameters, such as `type` and `key_id`.
    pub secrets: Vec<(String, Vec<(String, String)>)>,
    /// After its secrets and `sql`: no files, no extensions, no changing settings.
    pub lockdown: bool,
}

/// As duckdb-virtual-catalog's `vcatbridge_lockdown`, in its order: `temp_directory` refuses changes once external
/// access is off, and `enable_external_access` resolves attached paths through the local file system.
const LOCKDOWN: &str = "SET temp_directory = '';
SET autoload_known_extensions = false;
SET autoinstall_known_extensions = false;
SET allow_community_extensions = false;
SET enable_external_access = false;";

pub struct DuckDb {
    connection: Mutex<Connection>,
    read_only: bool,
}

impl DuckDb {
    pub fn open(settings: &Settings) -> Result<Arc<Self>, String> {
        let mode = if settings.read_only { AccessMode::ReadOnly } else { AccessMode::ReadWrite };
        let config = Config::default().access_mode(mode).map_err(|e| e.to_string())?;
        let connection = match &settings.path {
            Some(path) => Connection::open_with_flags(path, config),
            None => Connection::open_in_memory_with_flags(config),
        };
        let connection = connection.map_err(|e| e.to_string())?;
        connection.execute_batch("SET arrow_lossless_conversion = true").map_err(|e| e.to_string())?;
        for (name, params) in &settings.secrets {
            connection.execute_batch(&secret(name, params)?).map_err(|e| format!("secret {name}: {e}"))?;
        }
        if let Some(path) = &settings.sql {
            let sql = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
            connection.execute_batch(&sql).map_err(|e| format!("{}: {e}", path.display()))?;
        }
        if settings.lockdown {
            connection.execute_batch(LOCKDOWN).map_err(|e| format!("lockdown: {e}"))?;
            // A database in a file checkpoints through the local file system: disabled, the checkpoint is fatal.
            if settings.path.is_none() {
                connection
                    .execute_batch("SET disabled_filesystems = 'LocalFileSystem'")
                    .map_err(|e| format!("lockdown: {e}"))?;
            }
            connection.execute_batch("SET lock_configuration = true").map_err(|e| format!("lockdown: {e}"))?;
        }
        Ok(Arc::new(Self { connection: Mutex::new(connection), read_only: settings.read_only }))
    }

    /// A connection of its own, to the same database.
    pub fn connection(&self) -> Result<Connection, String> {
        self.connection.lock().expect("no panic holds it").try_clone().map_err(|e| e.to_string())
    }

    /// A connection of its own, whose tables by `schema.table` are those of `catalog`.
    pub(crate) fn connection_in(&self, catalog: &str) -> Result<Connection, String> {
        let connection = self.connection()?;
        let catalog = format!("\"{}\"", catalog.replace('"', "\"\""));
        connection.execute_batch(&format!("USE {catalog}")).map_err(|e| e.to_string())?;
        Ok(connection)
    }

    /// The catalog it opened with, which holds `path`.
    pub fn main_catalog(&self) -> Result<String, String> {
        let connection = self.connection.lock().expect("no panic holds it");
        connection.query_row("SELECT current_database()", [], |row| row.get(0)).map_err(|e| e.to_string())
    }

    /// Its catalogs: the database itself, and those attached to it.
    pub fn catalogs(&self) -> Result<Vec<String>, String> {
        let connection = self.connection.lock().expect("no panic holds it");
        let mut statement = connection
            .prepare("SELECT database_name FROM duckdb_databases() WHERE NOT internal ORDER BY 1")
            .map_err(|e| e.to_string())?;
        let names = statement.query_map([], |row| row.get(0)).map_err(|e| e.to_string())?;
        names.collect::<Result<_, _>>().map_err(|e| e.to_string())
    }
}

fn secret(name: &str, params: &[(String, String)]) -> Result<String, String> {
    let is_word = |text: &str| !text.is_empty() && text.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if !is_word(name) {
        return Err(format!("a secret's name must be letters, digits and _, not {name:?}"));
    }
    let params = params.iter().map(|(key, value)| match is_word(key) {
        true => Ok(format!("{key} '{}'", value.replace('\'', "''"))),
        false => Err(format!("secret {name}: a parameter must be letters, digits and _, not {key:?}")),
    });
    let params = params.collect::<Result<Vec<_>, _>>()?;
    Ok(format!("CREATE OR REPLACE SECRET {name} ({})", params.join(", ")))
}
