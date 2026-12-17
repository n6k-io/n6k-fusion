use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::time::Duration;

use percent_encoding::percent_decode_str;
use serde_yaml_ng::Value;
use url::Url;

use crate::config::env::{Lookup, filled};
use crate::config::fields::Fields;
use crate::config::perms::split_name;

const SSL_MODES: [&str; 5] = ["disable", "prefer", "require", "verify-ca", "verify-full"];

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Refresh {
    Listen,
    Poll(Duration),
    Off,
}

#[derive(Clone, PartialEq)]
pub enum Connection {
    /// `params` are `PostgresDatabase::connect`'s.
    Postgres {
        params: HashMap<String, String>,
        refresh: Refresh,
    },
    /// `(schema, name, path)`s.
    Files(Vec<(String, String, String)>),
    N6k {
        url: String,
        token: String,
        catalog: String,
    },
}

/// A file's relative path is from `base`.
pub fn parse(text: &str, base: &Path, lookup: Lookup<'_>) -> Result<BTreeMap<String, Connection>, String> {
    let named = Fields::parse(text)?.rest()?;
    if named.is_empty() {
        return Err("it has no connections".to_owned());
    }
    let connections = named.into_iter().map(|(name, value)| {
        let fields = Fields::new(&name, filled(&name, value, lookup)?)?;
        let connection = connection(&name, fields, base)?;
        Ok((name, connection))
    });
    connections.collect()
}

fn connection(name: &str, mut fields: Fields, base: &Path) -> Result<Connection, String> {
    let kinds = (fields.take("postgres"), fields.take("files"), fields.take("n6k"));
    let (connection, known) = match kinds {
        (Some(value), None, None) => {
            let at = fields.at("postgres");
            let params = match value {
                Value::String(url) => of_url(&url).map_err(|e| format!("{at}: {e}"))?,
                value => of_fields(&at, Fields::new(&at, value)?)?,
            };
            let refresh = match fields.take("schema_refresh") {
                None => Refresh::Listen,
                Some(value) => refresh_of(&value).ok_or_else(|| {
                    format!("{name}.schema_refresh must be listen, off, or how often to check, such as 30s")
                })?,
            };
            (Connection::Postgres { params, refresh }, "postgres, schema_refresh")
        }
        (None, Some(value), None) => {
            let at = fields.at("files");
            (Connection::Files(files_of(&at, Fields::new(&at, value)?, base)?), "files")
        }
        (None, None, Some(value)) => (n6k_of(name, &fields.at("n6k"), value)?, "n6k"),
        _ => return Err(format!("{name} must have one of postgres, files or n6k")),
    };
    fields.finish(known)?;
    Ok(connection)
}

fn refresh_of(value: &Value) -> Option<Refresh> {
    match value {
        // `off`, to YAML 1.1.
        Value::Bool(false) => Some(Refresh::Off),
        Value::String(text) if text == "off" => Some(Refresh::Off),
        Value::String(text) if text == "listen" => Some(Refresh::Listen),
        Value::String(text) => {
            let every = humantime::parse_duration(text).ok()?;
            (every >= Duration::from_secs(1)).then_some(Refresh::Poll(every))
        }
        _ => None,
    }
}

fn of_url(text: &str) -> Result<HashMap<String, String>, String> {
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
    params(given)
}

fn of_fields(at: &str, mut fields: Fields) -> Result<HashMap<String, String>, String> {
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
        ("db", fields.required("database")?),
    ];
    for (name, param) in [("password", "pass"), ("sslmode", "sslmode"), ("sslrootcert", "sslrootcert")] {
        given.extend(fields.text(name)?.map(|value| (param, value)));
    }
    fields.finish("host, port, database, user, password, sslmode, sslrootcert")?;
    params(given).map_err(|e| format!("{at}: {e}"))
}

fn params(given: Vec<(&str, String)>) -> Result<HashMap<String, String>, String> {
    let mut params = HashMap::from([("sslmode".to_owned(), "verify-full".to_owned())]);
    params.extend(given.into_iter().map(|(name, value)| (name.to_owned(), value)));
    for (param, name) in [("host", "host"), ("user", "user"), ("db", "database")] {
        if params[param].is_empty() {
            return Err(format!("it has no {name}"));
        }
    }
    if !SSL_MODES.contains(&params["sslmode"].as_str()) {
        return Err(format!("sslmode must be one of {}", SSL_MODES.join(", ")));
    }
    Ok(params)
}

fn files_of(at: &str, fields: Fields, base: &Path) -> Result<Vec<(String, String, String)>, String> {
    let files = fields.rest()?.into_iter().map(|(table, path)| {
        let (schema, name) = split_name(&table).map_err(|e| format!("{at}: {e}"))?;
        let Value::String(path) = path else {
            return Err(format!("{at}.{table} must be a path"));
        };
        let path = base.join(path).to_string_lossy().into_owned();
        Ok((schema, name, path))
    });
    let files: Vec<_> = files.collect::<Result<_, _>>()?;
    if files.is_empty() { Err(format!("{at} has no tables")) } else { Ok(files) }
}

fn n6k_of(name: &str, at: &str, value: Value) -> Result<Connection, String> {
    let (url, token, catalog) = match value {
        Value::String(url) => (url, None, None),
        value => {
            let mut fields = Fields::new(at, value)?;
            let given = (fields.required("url")?, fields.text("token")?, fields.text("catalog")?);
            fields.finish("url, token, catalog")?;
            given
        }
    };
    n6k_fusion_provider_n6k::WebSocket::new(&url).map_err(|e| format!("{at}: {e}"))?;
    Ok(Connection::N6k { url, token: token.unwrap_or_default(), catalog: catalog.unwrap_or_else(|| name.to_owned()) })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one(text: &str) -> Result<Connection, String> {
        let lookup = |name: &str| (name == "PW").then(|| "p@ss w/rd".to_owned());
        parse(text, Path::new("/etc/n6k"), &lookup).map(|mut all| all.pop_first().unwrap().1)
    }

    fn postgres(text: &str) -> (BTreeMap<String, String>, Refresh) {
        match one(text).unwrap() {
            Connection::Postgres { params, refresh } => (params.into_iter().collect(), refresh),
            _ => panic!("not Postgres"),
        }
    }

    fn expected(changes: &[(&str, &str)]) -> BTreeMap<String, String> {
        let all = [("host", "h"), ("port", "5432"), ("user", "u"), ("db", "d"), ("sslmode", "verify-full")];
        all.iter().chain(changes).map(|(name, value)| ((*name).to_owned(), (*value).to_owned())).collect()
    }

    #[test]
    fn postgres_by_url() {
        assert_eq!(postgres("a: { postgres: 'postgres://u@h/d' }"), (expected(&[]), Refresh::Listen));
        let (params, _) = postgres("a: { postgres: 'postgresql://u%20x:${PW}@[::1]:6000/d%2Fe?sslmode=disable' }");
        let changes = [
            ("host", "::1"),
            ("port", "6000"),
            ("user", "u x"),
            ("db", "d/e"),
            ("pass", "p@ss w/rd"),
            ("sslmode", "disable"),
        ];
        assert_eq!(params, expected(&changes));
    }

    #[test]
    fn postgres_by_fields() {
        let (params, _) = postgres("a: { postgres: { host: h, database: d, user: u, password: '${PW}' } }");
        assert_eq!(params, expected(&[("pass", "p@ss w/rd")]));
        let (params, _) = postgres("a: { postgres: { host: h, database: d, user: u, port: 6000, sslmode: require } }");
        assert_eq!(params, expected(&[("port", "6000"), ("sslmode", "require")]));
    }

    #[test]
    fn schema_refresh() {
        let with = |refresh: &str| one(&format!("a: {{ postgres: 'postgres://u@h/d', schema_refresh: {refresh} }}"));
        for (text, refresh) in [
            ("listen", Refresh::Listen),
            ("30s", Refresh::Poll(Duration::from_secs(30))),
            ("5m", Refresh::Poll(Duration::from_secs(300))),
            ("off", Refresh::Off),
            ("false", Refresh::Off),
        ] {
            assert!(matches!(with(text).unwrap(), Connection::Postgres { refresh: r, .. } if r == refresh), "{text}");
        }
        for text in ["30", "0s", "true", "on", "{ poll: 30s }"] {
            let error = with(text).err().unwrap();
            assert_eq!(error, "a.schema_refresh must be listen, off, or how often to check, such as 30s", "{text}");
        }
    }

    #[test]
    fn files_are_beside_the_config() {
        let Connection::Files(files) = one("a: { files: { t: data/t.parquet, s.u: /u.parquet } }").unwrap() else {
            panic!("not files")
        };
        let of = |s: &str, t: &str, p: &str| (s.to_owned(), t.to_owned(), p.to_owned());
        let beside = Path::new("/etc/n6k").join("data/t.parquet");
        assert_eq!(files, [of("main", "t", beside.to_str().unwrap()), of("s", "u", "/u.parquet")]);
    }

    #[test]
    fn n6k() {
        let is = |text: &str, token: &str, catalog: &str| matches!(one(text).unwrap(), Connection::N6k { token: t, catalog: c, .. } if t == token && c == catalog);
        assert!(is("a: { n6k: 'n6ks://h' }", "", "a"));
        assert!(is("a: { n6k: { url: 'n6ks://h', token: '${PW}', catalog: b } }", "p@ss w/rd", "b"));
    }

    #[test]
    fn refuses() {
        for (text, error) in [
            ("{}", "it has no connections"),
            ("a: 1", "a must be a mapping"),
            ("a: {}", "a must have one of postgres, files or n6k"),
            ("a: { files: { t: t }, n6k: 'n6k://h' }", "a must have one of postgres, files or n6k"),
            ("a: { files: { t: t }, schema_refresh: off }", "a: \"schema_refresh\" is not one of files"),
            ("a: { files: {} }", "a.files has no tables"),
            ("a: { postgres: 'mysql://u@h/d' }", "a.postgres: its URL must start with postgres://"),
            ("a: { postgres: 'postgres://h/d' }", "a.postgres: it has no user"),
            ("a: { postgres: 'postgres://u@h' }", "a.postgres: it has no database"),
            (
                "a: { postgres: 'postgres://u@h/d?x=1' }",
                "a.postgres: its URL has \"x\", and takes only sslmode and sslrootcert",
            ),
            ("a: { postgres: { host: h } }", "a.postgres.user is missing"),
            (
                "a: { postgres: { host: h, user: u, database: d, pass: p } }",
                "a.postgres: \"pass\" is not one of host, port, database, user, password, sslmode, sslrootcert",
            ),
            ("a: { n6k: 'http://h' }", "a.n6k: an n6k url starts with n6k:// or n6ks://"),
        ] {
            assert_eq!(one(text).err().as_deref(), Some(error), "{text}");
        }
        assert!(one("a: { n6k: 'n6k://h' }\na: { n6k: 'n6k://h' }").err().unwrap().contains("duplicate"));
    }

    #[test]
    fn errors_do_not_repeat_a_secret() {
        for text in [
            "a: { postgres: { host: h, user: u, database: d, password: 12345 } }",
            "a: { postgres: { host: h, user: u, database: d, password: [12345] } }",
            "a: { postgres: 'postgres://u:12345@h:x/d' }",
            "a: { postgres: 'postgres://u:12345@h/d?sslmode=x' }",
        ] {
            assert!(!one(text).err().unwrap().contains("12345"), "{text}");
        }
    }
}
