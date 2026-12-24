use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use n6k_fusion_common::net::BlockNetworks;
use n6k_fusion_provider_postgres::{CHANNEL, Changes, PostgresProvider, TRIGGER, WatchError};
use percent_encoding::percent_decode_str;
use serde_yaml_ng::Value;
use url::Url;

use super::{Connection, Kind, Opened, Polled, Reading, Shared, Still, Watch};
use crate::config::connections::at_least_a_second;
use crate::config::fields::Fields;

pub const KIND: Kind = Kind { key: "postgres", known: "postgres, schema_refresh, max_downtime", parse };

const SSL_MODES: [&str; 5] = ["disable", "prefer", "require", "verify-ca", "verify-full"];

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Refresh {
    Listen,
    Poll(Duration),
    Off,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Postgres {
    /// `PostgresProvider::connect`'s.
    pub params: HashMap<String, String>,
    pub refresh: Refresh,
    pub block: BlockNetworks,
}

fn parse(
    reading: &Reading<'_>,
    at: &str,
    name: Option<&str>,
    value: Value,
    fields: &mut Fields,
) -> Result<Arc<dyn Connection>, String> {
    let of = fields.at("postgres");
    let needs_database = name.is_some();
    let params = match value {
        Value::String(url) => of_url(&url, needs_database).map_err(|e| format!("{of}: {e}"))?,
        value => of_fields(&of, Fields::new(&of, value)?, needs_database)?,
    };
    let refresh = match fields.take("schema_refresh") {
        None => Refresh::Listen,
        Some(value) => refresh_of(&value)
            .ok_or_else(|| format!("{at}.schema_refresh must be listen, off, or how often to check, such as 30s"))?,
    };
    Ok(Arc::new(Postgres { params, refresh, block: reading.block_networks() }))
}

#[async_trait]
impl Connection for Postgres {
    async fn open(&self, name: &str, _: Option<Shared>) -> Result<Opened, String> {
        let mut database = PostgresProvider::connect(self.params.clone(), None, &self.block).await?;
        let watch: Box<dyn Watch> = match self.refresh {
            Refresh::Off => Box::new(Still),
            Refresh::Poll(every) => Box::new(Polled(every)),
            Refresh::Listen => {
                let changes = database.changes().await.map_err(|why| cannot_watch(name, &why))?;
                // It may have changed before anyone listened.
                if let Some((now, _)) = database.refreshed().await.map_err(|e| e.to_string())? {
                    database = now;
                }
                Box::new(Listening(changes))
            }
        };
        let outage = Some(database.outage());
        Ok(Opened { database: Arc::new(database), watch, outage })
    }

    fn of(self: Arc<Self>, source: &str, of: Option<&str>) -> Result<Arc<dyn Connection>, String> {
        match of {
            Some(database) => {
                let mut params = self.params.clone();
                params.insert("db".to_owned(), database.to_owned());
                Ok(Arc::new(Postgres { params, refresh: self.refresh, block: self.block.clone() }))
            }
            None if self.params["db"].is_empty() => {
                Err(format!("{source} has no database: name one, as {source}.<database>"))
            }
            None => Ok(self),
        }
    }

    fn unnoticed(&self) -> Option<&'static str> {
        (self.refresh == Refresh::Off).then_some("with schema_refresh: off, nothing would notice")
    }
}

struct Listening(Changes);

#[async_trait]
impl Watch for Listening {
    async fn changed(&mut self, name: &str) -> Result<(), String> {
        self.0.next().await.map_err(|why| cannot_watch(name, &why))
    }
}

fn cannot_watch(name: &str, why: &WatchError) -> String {
    let poll = format!("with schema_refresh: 30s beside the postgres of {name} in connections.yml\n");
    match why {
        WatchError::NoTrigger => {
            let trigger = TRIGGER.replace('\n', "\n  ");
            format!(
                "no event trigger notifies {CHANNEL:?}, so schema changes would be missed.\n\n\
                 Run this in the database as an admin:\n\n  {trigger}\n\nOr poll instead, {poll}"
            )
        }
        WatchError::Disabled(trigger) => {
            let trigger = trigger.replace('"', "\"\"");
            format!(
                "{why}, so schema changes would be missed.\n\n\
                 Run this in the database as an admin:\n\n  ALTER EVENT TRIGGER \"{trigger}\" ENABLE;\n\n\
                 Or poll instead, {poll}"
            )
        }
        WatchError::NotHeard(_) => format!("{why}.\n\nPoll for schema changes instead, {poll}"),
        WatchError::Lost(_) => why.to_string(),
    }
}

fn refresh_of(value: &Value) -> Option<Refresh> {
    match value {
        // `off`, to YAML 1.1.
        Value::Bool(false) => Some(Refresh::Off),
        Value::String(text) if text == "off" => Some(Refresh::Off),
        Value::String(text) if text == "listen" => Some(Refresh::Listen),
        Value::String(text) => at_least_a_second(text).map(Refresh::Poll),
        _ => None,
    }
}

fn of_url(text: &str, needs_database: bool) -> Result<HashMap<String, String>, String> {
    let url = Url::parse(text).map_err(|e| format!("it is not a URL: {e}"))?;
    if !["postgres", "postgresql"].contains(&url.scheme()) {
        return Err("its URL must start with postgres://".to_owned());
    }
    let decoded = |text: &str| {
        let text = percent_decode_str(text).decode_utf8().map_err(|_| "its URL is not UTF-8")?;
        Ok::<_, String>(text.into_owned())
    };
    let host = url.host_str().unwrap_or_default().trim_start_matches('[').trim_end_matches(']');
    let mut given = vec![
        ("host", decoded(host)?),
        ("port", url.port().unwrap_or(5432).to_string()),
        ("user", decoded(url.username())?),
        ("db", decoded(url.path().trim_start_matches('/'))?),
    ];
    given.extend(url.password().map(decoded).transpose()?.map(|password| ("pass", password)));
    for (name, value) in url.query_pairs() {
        match &*name {
            "sslmode" => given.push(("sslmode", value.into_owned())),
            "sslrootcert" => given.push(("sslrootcert", value.into_owned())),
            _ => return Err(format!("its URL has {name:?}, and takes only sslmode and sslrootcert")),
        }
    }
    params(given, needs_database)
}

fn of_fields(at: &str, mut fields: Fields, needs_database: bool) -> Result<HashMap<String, String>, String> {
    let port = match fields.take("port") {
        None => Some(5432),
        Some(Value::Number(port)) => port.as_u64().and_then(|port| u16::try_from(port).ok()),
        Some(Value::String(port)) => port.parse().ok(),
        Some(_) => None,
    };
    let port = port.filter(|port| *port > 0).ok_or_else(|| format!("{at}.port is not a port"))?;
    let mut given = vec![
        ("host", fields.required("host")?),
        ("port", port.to_string()),
        ("user", fields.required("user")?),
        (
            "db",
            if needs_database { fields.required("database")? } else { fields.text("database")?.unwrap_or_default() },
        ),
    ];
    for (name, param) in [("password", "pass"), ("sslmode", "sslmode"), ("sslrootcert", "sslrootcert")] {
        given.extend(fields.text(name)?.map(|value| (param, value)));
    }
    fields.finish("host, port, database, user, password, sslmode, sslrootcert")?;
    params(given, needs_database).map_err(|e| format!("{at}: {e}"))
}

fn params(given: Vec<(&str, String)>, needs_database: bool) -> Result<HashMap<String, String>, String> {
    let mut params = HashMap::from([("sslmode".to_owned(), "verify-full".to_owned())]);
    params.extend(given.into_iter().map(|(name, value)| (name.to_owned(), value)));
    for (param, name) in [("host", "host"), ("user", "user"), ("db", "database")] {
        if params[param].is_empty() && (needs_database || param != "db") {
            return Err(format!("it has no {name}"));
        }
    }
    if !SSL_MODES.contains(&params["sslmode"].as_str()) {
        return Err(format!("sslmode must be one of {}", SSL_MODES.join(", ")));
    }
    Ok(params)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_disabled_trigger_is_told_to_be_enabled() {
        let said = cannot_watch("shop", &WatchError::Disabled("n6k_ddl".to_owned()));
        assert!(said.contains("ALTER EVENT TRIGGER \"n6k_ddl\" ENABLE;"), "{said}");
        assert!(!said.contains("CREATE"), "{said}");
    }
}
