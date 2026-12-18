use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::time::Duration;

use n6k_fusion_core::types::Type;
use n6k_fusion_provider_files::{DropboxSettings, S3Settings, Settings, TableSpec};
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
    Files {
        tables: Vec<TableSpec>,
        settings: Settings,
    },
    N6k {
        url: String,
        token: String,
        catalog: String,
    },
}

pub struct Connected {
    pub connection: Connection,
    pub max_downtime: Option<Duration>,
}

/// A file's relative path is from `base`.
pub fn parse(text: &str, base: &Path, lookup: Lookup<'_>) -> Result<BTreeMap<String, Connected>, String> {
    let named = Fields::parse(text)?.rest()?;
    if named.is_empty() {
        return Err("it has no connections".to_owned());
    }
    let connections = named.into_iter().map(|(name, value)| {
        let fields = Fields::new(&name, filled(&name, value, lookup)?)?;
        let connected = connected(&name, fields, base)?;
        Ok((name, connected))
    });
    connections.collect()
}

fn connected(name: &str, mut fields: Fields, base: &Path) -> Result<Connected, String> {
    let max_downtime = match fields.take("max_downtime") {
        None => None,
        Some(value) => {
            let max = value.as_str().and_then(at_least_a_second);
            Some(max.ok_or_else(|| format!("{name}.max_downtime must be how long, such as 10m"))?)
        }
    };
    let connection = connection(name, fields, base)?;
    let unnoticed = match &connection {
        Connection::Files { .. } => Some("files are never down"),
        Connection::Postgres { refresh: Refresh::Off, .. } => Some("with schema_refresh: off, nothing would notice"),
        Connection::Postgres { .. } | Connection::N6k { .. } => None,
    };
    match unnoticed.filter(|_| max_downtime.is_some()) {
        Some(why) => Err(format!("{name} cannot have a max_downtime: {why}")),
        None => Ok(Connected { connection, max_downtime }),
    }
}

fn at_least_a_second(text: &str) -> Option<Duration> {
    humantime::parse_duration(text).ok().filter(|time| *time >= Duration::from_secs(1))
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
            (Connection::Postgres { params, refresh }, "postgres, schema_refresh, max_downtime")
        }
        (None, Some(value), None) => {
            let at = fields.at("files");
            let tables = files_of(&at, Fields::new(&at, value)?, base)?;
            let s3 = fields.take("s3").map(|value| s3_of(Fields::new(fields.at("s3"), value)?)).transpose()?;
            let dropbox = fields
                .take("dropbox")
                .map(|value| dropbox_of(Fields::new(fields.at("dropbox"), value)?))
                .transpose()?;
            let settings = Settings { s3: s3.unwrap_or_default(), dropbox: dropbox.unwrap_or_default() };
            (Connection::Files { tables, settings }, "files, s3, dropbox, max_downtime")
        }
        (None, None, Some(value)) => (n6k_of(name, &fields.at("n6k"), value)?, "n6k, max_downtime"),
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
        Value::String(text) => at_least_a_second(text).map(Refresh::Poll),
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

fn s3_of(mut fields: Fields) -> Result<S3Settings, String> {
    let s3 = S3Settings {
        profile: fields.text("profile")?,
        region: fields.text("region")?,
        endpoint: fields.text("endpoint")?,
        access_key_id: fields.text("access_key_id")?,
        secret_access_key: fields.text("secret_access_key")?,
        session_token: fields.text("session_token")?,
    };
    fields.finish("profile, region, endpoint, access_key_id, secret_access_key, session_token")?;
    Ok(s3)
}

fn dropbox_of(mut fields: Fields) -> Result<DropboxSettings, String> {
    let dropbox = DropboxSettings {
        app_key: fields.text("app_key")?,
        app_secret: fields.text("app_secret")?,
        refresh_token: fields.text("refresh_token")?,
        access_token: fields.text("access_token")?,
    };
    fields.finish("app_key, app_secret, refresh_token, access_token")?;
    Ok(dropbox)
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
        parse(text, Path::new("/etc/n6k"), &lookup).map(|mut all| all.pop_first().unwrap().1.connection)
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
    fn max_downtime() {
        let with =
            |text: &str| parse(text, Path::new(""), &|_| None).map(|mut all| all.pop_first().unwrap().1.max_downtime);
        assert_eq!(with("a: { n6k: 'n6k://h' }"), Ok(None));
        assert_eq!(with("a: { n6k: 'n6k://h', max_downtime: 10m }"), Ok(Some(Duration::from_secs(600))));
        for (text, error) in [
            ("a: { n6k: 'n6k://h', max_downtime: 10 }", "a.max_downtime must be how long, such as 10m"),
            ("a: { n6k: 'n6k://h', max_downtime: 0s }", "a.max_downtime must be how long, such as 10m"),
            ("a: { files: { t: t }, max_downtime: 10m }", "a cannot have a max_downtime: files are never down"),
            (
                "a: { postgres: 'postgres://u@h/d', schema_refresh: off, max_downtime: 10m }",
                "a cannot have a max_downtime: with schema_refresh: off, nothing would notice",
            ),
        ] {
            assert_eq!(with(text), Err(error.to_owned()), "{text}");
        }
    }

    #[test]
    fn a_file_may_have_a_sheet_and_column_types() {
        let text = "a: { files: { t: { path: t.xlsx, sheet: S, columns: { year: INTEGER } } } }";
        let Connection::Files { tables: files, .. } = one(text).unwrap() else { panic!("not files") };
        let beside = Path::new("/etc/n6k").join("t.xlsx");
        let t = TableSpec {
            sheet: Some("S".to_owned()),
            columns: vec![("year".to_owned(), "INTEGER".parse().unwrap())],
            ..TableSpec::new("main", "t", beside.to_str().unwrap())
        };
        assert_eq!(files[0], t);
        for (text, error) in [
            ("a: { files: { t: { sheet: S } } }", "a.files.t.path is missing"),
            ("a: { files: { t: { path: t, columns: { y: NOPE } } } }", "a.files.t.columns.y: "),
            ("a: { files: { t: { path: t, columns: { y: 1 } } } }", "a.files.t.columns.y must be a type"),
            ("a: { files: { t: { path: t, other: 1 } } }", "\"other\" is not one of path, sheet, columns"),
            ("a: { files: { t: 1 } }", "a.files.t must be a path"),
        ] {
            let found = one(text).err().unwrap_or_else(|| panic!("{text} was taken"));
            assert!(found.contains(error), "{text}: {found}");
        }
    }

    #[test]
    fn files_may_be_remote_with_their_credentials() {
        let text = "a: { s3: { profile: prod, access_key_id: '${PW}' }, dropbox: { app_key: k }, \
                    files: { t: 's3://b/t/*.parquet', u: 'dropbox:///F/u.csv', v: 'https://h/v.csv?k=1' } }";
        let Connection::Files { tables, settings } = one(text).unwrap() else { panic!("not files") };
        let paths: Vec<_> = tables.iter().map(|t| t.path.as_str()).collect();
        assert_eq!(paths, ["s3://b/t/*.parquet", "dropbox:///F/u.csv", "https://h/v.csv?k=1"]);
        let s3 = S3Settings {
            profile: Some("prod".to_owned()),
            access_key_id: Some("p@ss w/rd".to_owned()),
            ..Default::default()
        };
        assert_eq!(
            settings,
            Settings { s3, dropbox: DropboxSettings { app_key: Some("k".to_owned()), ..Default::default() } }
        );
        for (text, error) in [
            ("a: { s3: { bucket: b }, files: { t: t } }", "a.s3: \"bucket\" is not one of profile"),
            ("a: { dropbox: { token: t }, files: { t: t } }", "a.dropbox: \"token\" is not one of app_key"),
            ("a: { s3: { region: r }, postgres: 'postgres://u@h/d' }", "\"s3\" is not one of postgres"),
        ] {
            let found = one(text).err().unwrap_or_else(|| panic!("{text} was taken"));
            assert!(found.contains(error), "{text}: {found}");
        }
    }

    #[test]
    fn files_are_beside_the_config() {
        let Connection::Files { tables: files, .. } =
            one("a: { files: { t: data/t.parquet, s.u: /u.parquet } }").unwrap()
        else {
            panic!("not files")
        };
        let of = |s: &str, t: &str, p: &str| TableSpec::new(s, t, p);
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
            (
                "a: { files: { t: t }, schema_refresh: off }",
                "a: \"schema_refresh\" is not one of files, s3, dropbox, max_downtime",
            ),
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
