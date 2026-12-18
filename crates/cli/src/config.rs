pub mod connections;
mod env;
mod fields;
pub mod perms;
pub mod schema;

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use n6k_fusion_core::grants::GrantSpec;

use crate::config::connections::{Connected, Connection};
use crate::config::perms::Docs;
use crate::config::schema::Which;

#[derive(Clone)]
pub struct Catalog {
    pub connection: Connection,
    /// How long it may be down before the server stops.
    pub max_downtime: Option<Duration>,
    /// The entry of `sources` it is of, which it shares with others.
    pub source: Option<String>,
    pub grants: Vec<GrantSpec>,
    pub docs: Docs,
}

pub type Config = BTreeMap<String, Catalog>;

pub fn load(connections: &Path, perms: &Path) -> Result<Config, String> {
    let read = |path: &Path| std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()));
    let (connections_text, perms_text) = (read(connections)?, read(perms)?);
    let problems: Vec<String> =
        [(connections, Which::Connections, &connections_text), (perms, Which::Perms, &perms_text)]
            .into_iter()
            .flat_map(|(path, which, text)| {
                schema::problems(which, text).into_iter().map(|p| format!("{}: {p}", path.display()))
            })
            .collect();
    if !problems.is_empty() {
        return Err(problems.join("\n"));
    }
    let base = connections.parent().unwrap_or(Path::new(""));
    let connected = connections::parse(&connections_text, base, &|name| std::env::var(name).ok());
    let connected = connected.map_err(|e| format!("{}: {e}", connections.display()))?;
    let granted = perms::parse(&perms_text).map_err(|e| format!("{}: {e}", perms.display()))?;
    joined(connected, granted)
}

fn joined(
    connections: BTreeMap<String, Connected>,
    mut granted: BTreeMap<String, perms::Catalog>,
) -> Result<Config, String> {
    let mut config = Config::new();
    let mut problems = Vec::new();
    for (name, Connected { connection, max_downtime, source }) in connections {
        match granted.remove(&name) {
            Some(perms::Catalog { grants, docs }) => {
                config.insert(name, Catalog { connection, max_downtime, source, grants, docs });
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
        let connections = connections::parse(connections, Path::new(""), &|_| None).unwrap();
        let error = joined(connections, perms::parse(perms).unwrap()).err().unwrap();
        assert_eq!(error, "a has a connection and no perms; c has perms and no connection");
    }
}
