pub mod connections;
mod env;
pub mod fields;
pub mod perms;
pub mod schema;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use n6k_fusion_protocol::limits::DatabaseLimits;
use n6k_fusion_protocol::provider::GrantSpec;

use crate::config::connections::Connected;
use crate::config::perms::Docs;
use crate::config::schema::Which;
use crate::kinds::Connection;

#[derive(Clone)]
pub struct Catalog {
    pub connection: Arc<dyn Connection>,
    /// How long it may be down before the server stops.
    pub max_downtime: Option<Duration>,
    pub limits: Option<Arc<DatabaseLimits>>,
    /// The entry of `sources` it is of, which it shares with others.
    pub source: Option<String>,
    pub grants: Vec<GrantSpec>,
    pub docs: Docs,
}

pub type Config = BTreeMap<String, Catalog>;

pub fn load(connections: &Path, perms: &Path, sandbox: bool) -> Result<Config, String> {
    let (connections_text, perms_text) = (read(connections)?, read(perms)?);
    let mut problems = checked(connections, Which::Connections, &connections_text);
    problems.extend(checked(perms, Which::Perms, &perms_text));
    if !problems.is_empty() {
        return Err(problems.join("\n"));
    }
    let connected = connected(connections, &connections_text, sandbox)?;
    let granted = perms::parse(&perms_text).map_err(|e| format!("{}: {e}", perms.display()))?;
    joined(connected, granted)
}

pub fn load_connections(connections: &Path, sandbox: bool) -> Result<BTreeMap<String, Connected>, String> {
    let text = read(connections)?;
    let problems = checked(connections, Which::Connections, &text);
    if !problems.is_empty() {
        return Err(problems.join("\n"));
    }
    connected(connections, &text, sandbox)
}

fn read(path: &Path) -> Result<String, String> {
    std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))
}

fn checked(path: &Path, which: Which, text: &str) -> Vec<String> {
    schema::problems(which, text).into_iter().map(|p| format!("{}: {p}", path.display())).collect()
}

/// Under `sandbox`, no environment variable is read.
fn connected(path: &Path, text: &str, sandbox: bool) -> Result<BTreeMap<String, Connected>, String> {
    let base = path.parent().unwrap_or(Path::new(""));
    let lookup = |name: &str| if sandbox { None } else { std::env::var(name).ok() };
    connections::parse(text, base, &lookup, sandbox).map_err(|e| format!("{}: {e}", path.display()))
}

fn joined(
    connections: BTreeMap<String, Connected>,
    mut granted: BTreeMap<String, perms::Catalog>,
) -> Result<Config, String> {
    let mut config = Config::new();
    let mut problems = Vec::new();
    for (name, Connected { connection, max_downtime, limits, source }) in connections {
        match granted.remove(&name) {
            Some(perms::Catalog { grants, docs }) => {
                config.insert(name, Catalog { connection, max_downtime, limits, source, grants, docs });
            }
            None => problems.push(format!("{name} has a connection and no perms")),
        }
    }
    problems.extend(granted.into_keys().map(|name| format!("{name} has perms and no connection")));
    if problems.is_empty() { Ok(config) } else { Err(problems.join("; ")) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_catalog_is_in_both_files() {
        let connections = "catalogs: { a: { files: { t: t.parquet } }, b: { files: { t: t.parquet } } }";
        let perms = "catalogs: { b: { tables: { t: { select: true } } }, c: { tables: { t: { select: true } } } }";
        let connections = connections::parse(connections, Path::new(""), &|_| None, false).unwrap();
        let error = joined(connections, perms::parse(perms).unwrap()).err().unwrap();
        assert_eq!(error, "a has a connection and no perms; c has perms and no connection");
    }
}
