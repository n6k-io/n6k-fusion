use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use n6k_fusion_protocol::limits::{DatabaseLimits, Limit};
use n6k_fusion_provider_files::{DropboxSettings, S3Settings, Settings};
use n6k_fusion_serving::places::QUEUE_TIME;
use serde_yaml_ng::Value;

use crate::config::env::{Lookup, filled};
use crate::config::fields::Fields;
use crate::kinds::{Connection, KINDS, Reading as KindReading};

#[derive(Clone)]
pub struct Connected {
    pub connection: Arc<dyn Connection>,
    pub max_downtime: Option<Duration>,
    /// Which the catalogs of a source share.
    pub limits: Option<Arc<DatabaseLimits>>,
    /// The entry of `sources` it is of; `None` where it is written in place.
    pub source: Option<String>,
}

/// A file's relative path is from `base`.
/// `sandbox`: as `--sandbox` gives it.
pub fn parse(
    text: &str,
    base: &Path,
    lookup: Lookup<'_>,
    sandbox: bool,
) -> Result<BTreeMap<String, Connected>, String> {
    let mut root = Fields::parse(text)?;
    let auth = match root.take("auth") {
        None => Settings::default(),
        Some(value) => auth_of(Fields::new("auth", filled("auth", value, lookup)?)?)?,
    };
    let sources = match root.take("sources") {
        None => Vec::new(),
        Some(value) => Fields::new("sources", value)?.rest()?,
    };
    let catalogs = root.take("catalogs");
    root.finish("auth, sources, catalogs")?;
    let catalogs = catalogs.ok_or("it has no catalogs")?;
    let reading = Reading { base, auth: &auth, lookup, sandbox };
    let sources = sources.into_iter().map(|(name, value)| {
        let connected = reading.connected(&format!("sources.{name}"), None, value)?;
        Ok::<_, String>((name, connected))
    });
    let sources: BTreeMap<String, Connected> = sources.collect::<Result<_, _>>()?;
    let named = Fields::new("catalogs", catalogs)?.rest()?;
    if named.is_empty() {
        return Err("it has no catalogs".to_owned());
    }
    let catalogs = named.into_iter().map(|(name, value)| {
        let at = format!("catalogs.{name}");
        let connected = match value {
            Value::String(reference) => referenced(&at, &reference, &sources)?,
            value => reading.connected(&at, Some(&name), value)?,
        };
        Ok((name, connected))
    });
    catalogs.collect()
}

fn auth_of(mut fields: Fields) -> Result<Settings, String> {
    let s3 = fields.take("s3").map(|value| s3_of(Fields::new(fields.at("s3"), value)?)).transpose()?;
    let dropbox =
        fields.take("dropbox").map(|value| dropbox_of(Fields::new(fields.at("dropbox"), value)?)).transpose()?;
    fields.finish("s3, dropbox")?;
    Ok(Settings { s3: s3.unwrap_or_default(), dropbox: dropbox.unwrap_or_default(), ..Default::default() })
}

/// `reference` is `source`, or `source.catalog` of a source that has more than one.
fn referenced(at: &str, reference: &str, sources: &BTreeMap<String, Connected>) -> Result<Connected, String> {
    let (source, of) = match reference.split_once('.') {
        Some((source, of)) => (source, Some(of)),
        None => (reference, None),
    };
    let Some(found) = sources.get(source) else {
        return Err(format!("{at}: there is no source named {source:?}"));
    };
    if of == Some("") {
        return Err(format!("{at}: {reference:?} names no catalog of {source}"));
    }
    let connection = Arc::clone(&found.connection).of(source, of).map_err(|e| format!("{at}: {e}"))?;
    let (max_downtime, limits) = (found.max_downtime, found.limits.clone());
    Ok(Connected { connection, source: Some(source.to_owned()), max_downtime, limits })
}

struct Reading<'a> {
    base: &'a Path,
    auth: &'a Settings,
    lookup: Lookup<'a>,
    sandbox: bool,
}

impl Reading<'_> {
    /// `name`: the catalog an n6k server is asked for, unless it says, and a Postgres database must be named; `None` in
    /// `sources`, where a catalog that refers to it names them.
    fn connected(&self, at: &str, name: Option<&str>, value: Value) -> Result<Connected, String> {
        let mut fields = Fields::new(at, filled(at, value, self.lookup)?)?;
        let max_downtime = match fields.take("max_downtime") {
            None => None,
            Some(value) => {
                let max = value.as_str().and_then(at_least_a_second);
                Some(max.ok_or_else(|| format!("{at}.max_downtime must be how long, such as 10m"))?)
            }
        };
        let limits =
            fields.take("limits").map(|value| limits_of(Fields::new(fields.at("limits"), value)?)).transpose()?;
        let connection = self.connection(at, name, fields)?;
        match connection.unnoticed().filter(|_| max_downtime.is_some()) {
            Some(why) => Err(format!("{at} cannot have a max_downtime: {why}")),
            None => Ok(Connected { connection, max_downtime, limits, source: None }),
        }
    }

    fn connection(&self, at: &str, name: Option<&str>, mut fields: Fields) -> Result<Arc<dyn Connection>, String> {
        let mut given: Vec<_> = KINDS.iter().filter_map(|kind| Some((kind, fields.take(kind.key)?))).collect();
        let (kind, value) = match (given.pop(), given.is_empty()) {
            (Some(one), true) => one,
            _ => {
                let keys: Vec<&str> = KINDS.iter().map(|kind| kind.key).collect();
                let (last, rest) = keys.split_last().expect("there are kinds");
                return Err(format!("{at} must have one of {} or {last}", rest.join(", ")));
            }
        };
        let reading = KindReading { base: self.base, auth: self.auth, sandbox: self.sandbox };
        let connection = (kind.parse)(&reading, at, name, value, &mut fields)?;
        fields.finish(kind.known)?;
        Ok(connection)
    }
}

pub fn at_least_a_second(text: &str) -> Option<Duration> {
    humantime::parse_duration(text).ok().filter(|time| *time >= Duration::from_secs(1))
}

fn limits_of(mut fields: Fields) -> Result<Arc<DatabaseLimits>, String> {
    let mut time = |key: &str| match fields.text(key)? {
        None => Ok(None),
        Some(text) => match humantime::parse_duration(&text) {
            Ok(time) => Ok(Some(time)),
            Err(_) => Err(format!("{} must be how long, such as 30s", fields.at(key))),
        },
    };
    let (query_time, queue_time) = (time("query_time")?, time("queue_time")?);
    if query_time.is_some_and(|time| time.is_zero()) {
        return Err(format!("{} must be how long, such as 30s", fields.at("query_time")));
    }
    let places = match fields.take("parallel_queries") {
        None => None,
        Some(value) => {
            let most = value.as_u64().and_then(|most| NonZeroUsize::new(usize::try_from(most).ok()?));
            Some(most.ok_or_else(|| format!("{} must be how many, such as 10", fields.at("parallel_queries")))?)
        }
    };
    fields.finish("parallel_queries, queue_time, query_time")?;
    let (places, queue_time) = (places.map(Limit::new), queue_time.unwrap_or(QUEUE_TIME));
    Ok(Arc::new(DatabaseLimits { places, queue_time, query_time }))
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

#[cfg(test)]
mod tests {
    use n6k_fusion_provider_files::TableSpec;

    use super::*;
    use crate::kinds::databricks::Databricks;
    use crate::kinds::files::Files;
    use crate::kinds::mysql::MySql;
    use crate::kinds::n6k::N6k;
    use crate::kinds::postgres::{Postgres, Refresh};

    fn of<T: 'static>(connection: &Arc<dyn Connection>) -> Option<&T> {
        (&**connection as &dyn std::any::Any).downcast_ref::<T>()
    }

    fn pg(connection: &Arc<dyn Connection>) -> &Postgres {
        of(connection).expect("not Postgres")
    }

    fn all(text: &str) -> Result<BTreeMap<String, Connected>, String> {
        let lookup = |name: &str| (name == "PW").then(|| "p@ss w/rd".to_owned());
        parse(text, Path::new("/etc/n6k"), &lookup, false)
    }

    /// As `--sandbox` reads it.
    fn sandboxed(text: &str) -> Result<Arc<dyn Connection>, String> {
        let text = format!("catalogs: {{ {text} }}");
        let all = parse(&text, Path::new("/etc/n6k"), &|_| None, true);
        all.map(|mut all| all.pop_first().unwrap().1.connection)
    }

    #[test]
    fn sandbox_blocks_what_each_kind_reaches() {
        use n6k_fusion_common::net::BlockNetworks;

        use crate::kinds::duckdb::DuckDb;

        let files = sandboxed("a: { files: { t: 's3://b/t.csv' } }").unwrap();
        let Files { settings, .. } = of::<Files>(&files).unwrap().clone();
        assert!(settings.block_local_files);
        assert_eq!(settings.env, Some(Default::default()));
        assert_eq!(settings.block_networks, BlockNetworks::sandbox());

        let duck = sandboxed("a: { duckdb: {} }").unwrap();
        assert!(of::<DuckDb>(&duck).unwrap().settings.lockdown);
        for local in
            ["a: { duckdb: ./x.duckdb }", "a: { duckdb: { path: ./x.duckdb } }", "a: { duckdb: { sql: ./b.sql } }"]
        {
            let error = sandboxed(local).err().unwrap_or_else(|| panic!("{local}"));
            assert!(error.contains("--sandbox"), "{local}: {error}");
        }

        let postgres = sandboxed("a: { postgres: 'postgres://u@h/d' }").unwrap();
        assert_eq!(pg(&postgres).block, BlockNetworks::sandbox());
        let remote = sandboxed("a: { n6k: 'n6k://h' }").unwrap();
        assert_eq!(of::<N6k>(&remote).unwrap().block, BlockNetworks::sandbox());
        let my = sandboxed("a: { mysql: 'mysql://u@h:3306' }").unwrap();
        assert_eq!(of::<MySql>(&my).unwrap().block, BlockNetworks::sandbox());
    }

    #[test]
    fn sandbox_reads_no_environment_variable() {
        let error = sandboxed("a: { postgres: 'postgres://u:${PW}@h/d' }").err().unwrap();
        assert!(error.contains("the environment variable PW is not set"), "{error}");
    }

    /// `text`: the catalogs.
    fn one(text: &str) -> Result<Arc<dyn Connection>, String> {
        all(&format!("catalogs: {{ {text} }}")).map(|mut all| all.pop_first().unwrap().1.connection)
    }

    fn postgres(text: &str) -> (BTreeMap<String, String>, Refresh) {
        let Postgres { params, refresh, .. } = pg(&one(text).unwrap()).clone();
        (params.into_iter().collect(), refresh)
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
            assert_eq!(pg(&with(text).unwrap()).refresh, refresh, "{text}");
        }
        for text in ["30", "0s", "true", "on", "{ poll: 30s }"] {
            let error = with(text).err().unwrap();
            assert_eq!(
                error, "catalogs.a.schema_refresh must be listen, off, or how often to check, such as 30s",
                "{text}"
            );
        }
    }

    #[test]
    fn limits() {
        let with = |catalogs: &str| parse(catalogs, Path::new(""), &|_| None, false);
        let all = with(
            "sources: { s: { mysql: 'mysql://u@h', limits: { parallel_queries: 10, query_time: 30s } }, \
                        t: { postgres: 'postgres://u@h', limits: { parallel_queries: 2, queue_time: 0s } } }\n\
             catalogs: { a: s, b: s, c: t.x, d: t.y, e: { mysql: 'mysql://u@h' } }",
        );
        let all = all.unwrap();
        let of = |name: &str| all[name].limits.clone();
        let (a, c) = (of("a").unwrap(), of("c").unwrap());
        assert!(Arc::ptr_eq(&a, &of("b").unwrap()) && Arc::ptr_eq(&c, &of("d").unwrap()) && of("e").is_none());
        let told = |of: &DatabaseLimits| (of.places.as_ref().map(|limit| limit.most()), of.query_time, of.queue_time);
        assert_eq!(told(&a), (Some(10), Some(Duration::from_secs(30)), QUEUE_TIME));
        assert_eq!(told(&c), (Some(2), None, Duration::ZERO));
        for (limits, error) in [
            ("{ parallel_queries: 0 }", "catalogs.a.limits.parallel_queries must be how many, such as 10"),
            ("{ query_time: 0s }", "catalogs.a.limits.query_time must be how long, such as 30s"),
            ("{ queue_time: soon }", "catalogs.a.limits.queue_time must be how long, such as 30s"),
            ("{ memory: 1 }", "catalogs.a.limits: \"memory\" is not one of parallel_queries, queue_time, query_time"),
        ] {
            let refused = with(&format!("catalogs: {{ a: {{ mysql: 'mysql://u@h', limits: {limits} }} }}"));
            assert_eq!(refused.err().as_deref(), Some(error));
        }
    }

    #[test]
    fn max_downtime() {
        let with = |text: &str| {
            let text = format!("catalogs: {{ {text} }}");
            parse(&text, Path::new(""), &|_| None, false).map(|mut all| all.pop_first().unwrap().1.max_downtime)
        };
        assert_eq!(with("a: { n6k: 'n6k://h' }"), Ok(None));
        assert_eq!(with("a: { n6k: 'n6k://h', max_downtime: 10m }"), Ok(Some(Duration::from_secs(600))));
        for (text, error) in [
            ("a: { n6k: 'n6k://h', max_downtime: 10 }", "catalogs.a.max_downtime must be how long, such as 10m"),
            ("a: { n6k: 'n6k://h', max_downtime: 0s }", "catalogs.a.max_downtime must be how long, such as 10m"),
            (
                "a: { files: { t: t }, max_downtime: 10m }",
                "catalogs.a cannot have a max_downtime: files are never down",
            ),
            (
                "a: { postgres: 'postgres://u@h/d', schema_refresh: off, max_downtime: 10m }",
                "catalogs.a cannot have a max_downtime: with schema_refresh: off, nothing would notice",
            ),
        ] {
            assert_eq!(with(text), Err(error.to_owned()), "{text}");
        }
    }

    #[test]
    fn a_file_may_have_a_sheet_and_column_types() {
        let text = "a: { files: { t: { path: t.xlsx, sheet: S, columns: { year: INTEGER } } } }";
        let files = of::<Files>(&one(text).unwrap()).expect("not files").tables.clone();
        let beside = Path::new("/etc/n6k").join("t.xlsx");
        let t = TableSpec {
            sheet: Some("S".to_owned()),
            columns: vec![("year".to_owned(), "INTEGER".parse().unwrap())],
            ..TableSpec::new("main", "t", beside.to_str().unwrap())
        };
        assert_eq!(files[0], t);
        for (text, error) in [
            ("a: { files: { t: { sheet: S } } }", "catalogs.a.files.t.path is missing"),
            ("a: { files: { t: { path: t, columns: { y: NOPE } } } }", "catalogs.a.files.t.columns.y: "),
            ("a: { files: { t: { path: t, columns: { y: 1 } } } }", "catalogs.a.files.t.columns.y must be a type"),
            ("a: { files: { t: { path: t, other: 1 } } }", "\"other\" is not one of path, sheet, columns"),
            ("a: { files: { t: 1 } }", "catalogs.a.files.t must be a path"),
        ] {
            let found = one(text).err().unwrap_or_else(|| panic!("{text} was taken"));
            assert!(found.contains(error), "{text}: {found}");
        }
    }

    #[test]
    fn files_take_the_credentials_of_auth() {
        let text = "auth: { s3: { profile: prod, access_key_id: '${PW}' }, dropbox: { app_key: k } }\n\
                    catalogs: { a: { files: { t: 's3://b/t/*.parquet', u: 'dropbox:///F/u.csv', v: 'https://h/v.csv?k=1' } } }";
        let connection = all(text).unwrap().pop_first().unwrap().1.connection;
        let Files { tables, settings, .. } = of::<Files>(&connection).expect("not files").clone();
        let paths: Vec<_> = tables.iter().map(|t| t.path.as_str()).collect();
        assert_eq!(paths, ["s3://b/t/*.parquet", "dropbox:///F/u.csv", "https://h/v.csv?k=1"]);
        let s3 = S3Settings {
            profile: Some("prod".to_owned()),
            access_key_id: Some("p@ss w/rd".to_owned()),
            ..Default::default()
        };
        assert_eq!(
            settings,
            Settings {
                s3,
                dropbox: DropboxSettings { app_key: Some("k".to_owned()), ..Default::default() },
                ..Default::default()
            }
        );
        for (text, error) in [
            (
                "auth: { s3: { bucket: b } }\ncatalogs: { a: { files: { t: t } } }",
                "auth.s3: \"bucket\" is not one of profile",
            ),
            (
                "auth: { dropbox: { token: t } }\ncatalogs: { a: { files: { t: t } } }",
                "auth.dropbox: \"token\" is not one of app_key",
            ),
            ("auth: { ftp: {} }\ncatalogs: { a: { files: { t: t } } }", "auth: \"ftp\" is not one of s3, dropbox"),
            ("catalogs: { a: { s3: { region: r }, files: { t: t } } }", "\"s3\" is not one of files, max_downtime"),
        ] {
            let found = all(text).err().unwrap_or_else(|| panic!("{text} was taken"));
            assert!(found.contains(error), "{text}: {found}");
        }
    }

    #[test]
    fn catalogs_share_a_source() {
        let text = "sources:\n\
                    \x20 pg: { postgres: 'postgres://u@h', schema_refresh: off }\n\
                    \x20 remote: { n6k: 'n6k://h', max_downtime: 10m }\n\
                    \x20 lake: { files: { t: t.parquet } }\n\
                    catalogs: { shop: pg.shop, crm: pg.crm, app: remote.app, dev: lake }";
        let all = all(text).unwrap();
        let from = |name: &str| (all[name].source.as_deref(), all[name].max_downtime.is_some());
        let shop = pg(&all["shop"].connection);
        assert_eq!(
            (shop.params["db"].as_str(), shop.refresh, from("shop")),
            ("shop", Refresh::Off, (Some("pg"), false))
        );
        assert_eq!((pg(&all["crm"].connection).params["db"].as_str(), from("crm")), ("crm", (Some("pg"), false)));
        let app = of::<N6k>(&all["app"].connection).unwrap();
        assert_eq!((app.catalog.as_str(), from("app")), ("app", (Some("remote"), true)));
        assert!(of::<Files>(&all["dev"].connection).is_some());
        assert_eq!(from("dev"), (Some("lake"), false));
    }

    #[test]
    fn a_source_with_one_catalog_is_named_alone() {
        let text = "sources: { pg: { postgres: 'postgres://u@h/d' }, remote: { n6k: { url: 'n6k://h', catalog: c } } }\n\
                    catalogs: { a: pg, b: remote, c: pg.other }";
        let all = all(text).unwrap();
        assert_eq!(pg(&all["a"].connection).params["db"], "d");
        assert_eq!(of::<N6k>(&all["b"].connection).unwrap().catalog, "c");
        assert_eq!(pg(&all["c"].connection).params["db"], "other");
    }

    #[test]
    fn refuses_a_reference() {
        let sources =
            "sources: { pg: { postgres: 'postgres://u@h' }, remote: { n6k: 'n6k://h' }, lake: { files: { t: t } } }";
        for (catalogs, error) in [
            ("a: nope", "catalogs.a: there is no source named \"nope\""),
            ("a: nope.x", "catalogs.a: there is no source named \"nope\""),
            ("a: pg", "catalogs.a: pg has no database: name one, as pg.<database>"),
            ("a: remote", "catalogs.a: remote has no catalog: name one, as remote.<catalog>"),
            ("a: lake.x", "catalogs.a: lake is files, which are one catalog: name it as lake"),
            ("a: pg.", "catalogs.a: \"pg.\" names no catalog of pg"),
        ] {
            let text = format!("{sources}\ncatalogs: {{ {catalogs} }}");
            assert_eq!(all(&text).err().as_deref(), Some(error), "{catalogs}");
        }
        let error = all("sources: { pg: { postgres: 'mysql://u@h' } }\ncatalogs: { a: { files: { t: t } } }");
        assert_eq!(error.err().as_deref(), Some("sources.pg.postgres: its URL must start with postgres://"));
    }

    #[test]
    fn files_are_beside_the_config() {
        let connection = one("a: { files: { t: data/t.parquet, s.u: /u.parquet } }").unwrap();
        let files = of::<Files>(&connection).expect("not files").tables.clone();
        let of = |s: &str, t: &str, p: &str| TableSpec::new(s, t, p);
        let beside = Path::new("/etc/n6k").join("data/t.parquet");
        assert_eq!(files, [of("main", "t", beside.to_str().unwrap()), of("s", "u", "/u.parquet")]);
    }

    #[test]
    fn n6k() {
        let is = |text: &str, token: &str, catalog: &str| {
            let n6k = of::<N6k>(&one(text).unwrap()).cloned().unwrap();
            n6k.token == token && n6k.catalog == catalog
        };
        assert!(is("a: { n6k: 'n6ks://h' }", "", "a"));
        assert!(is("a: { n6k: { url: 'n6ks://h', token: '${PW}', catalog: b } }", "p@ss w/rd", "b"));
    }

    #[test]
    fn mysql() {
        let connection = one("a: { mysql: 'mysql://u:${PW}@h:3306' }").unwrap();
        assert_eq!(of::<MySql>(&connection).unwrap().url, "mysql://u:p%40ss%20w%2Frd@h:3306");
        for (text, error) in [
            ("a: { mysql: 'postgres://u@h' }", "catalogs.a.mysql: its URL must start with mysql://"),
            ("a: { mysql: { host: h } }", "catalogs.a.mysql must be a mysql:// URL"),
            (
                "a: { mysql: 'mysql://u@h', max_downtime: 10m }",
                "catalogs.a cannot have a max_downtime: nothing watches MySQL",
            ),
        ] {
            assert_eq!(one(text).err().as_deref(), Some(error), "{text}");
        }
    }

    #[test]
    fn databricks() {
        use n6k_fusion_provider_databricks::Auth;

        let text = "a: { databricks: { host: h.example.com, warehouse: w, catalog: main, token: '${PW}' } }";
        let connection = one(text).unwrap();
        let of_it = of::<Databricks>(&connection).unwrap();
        assert_eq!(of_it.settings.url, "https://h.example.com");
        assert_eq!(of_it.catalog.as_deref(), Some("main"));
        assert!(of_it.settings.auth == Auth::Token("p@ss w/rd".to_owned()));
        let login = "catalogs.a.databricks must have either token, or client_id and refresh_token";
        let host =
            "catalogs.a.databricks.host must be a hostname alone, such as dbc-a1b2c3d4-e5f6.cloud.databricks.com";
        for (fields, error) in [
            ("host: h, warehouse: w, catalog: c", login),
            ("host: h, warehouse: w, catalog: c, token: t, refresh_token: r, client_id: i", login),
            ("host: h, warehouse: w, catalog: c, refresh_token: r", login),
            ("host: h, warehouse: w, catalog: c, token: t, client_secret: s", login),
            ("host: h, warehouse: w, token: t", "catalogs.a.databricks.catalog is missing"),
            ("host: h, catalog: c, token: t", "catalogs.a.databricks.warehouse is missing"),
            ("host: 'https://h', warehouse: w, catalog: c, token: t", host),
            ("host: 'h:80', warehouse: w, catalog: c, token: t", host),
            ("host: 'u@h', warehouse: w, catalog: c, token: t", host),
            ("host: 'h/x', warehouse: w, catalog: c, token: t", host),
        ] {
            assert_eq!(one(&format!("a: {{ databricks: {{ {fields} }} }}")).err().as_deref(), Some(error), "{fields}");
        }
        let source = "sources: { dbx: { databricks: { host: h, warehouse: w, token: t } } }\ncatalogs: ";
        assert!(all(&format!("{source}{{ a: dbx.main, b: dbx.other }}")).is_ok());
        let error = all(&format!("{source}{{ a: dbx }}")).err().unwrap();
        assert!(error.contains("name one of its as dbx.main"), "{error}");
    }

    #[test]
    fn refuses() {
        for (text, error) in [
            ("a: 1", "catalogs.a must be a mapping"),
            ("a: {}", "catalogs.a must have one of postgres, files, n6k, duckdb, mysql or databricks"),
            (
                "a: { files: { t: t }, n6k: 'n6k://h' }",
                "catalogs.a must have one of postgres, files, n6k, duckdb, mysql or databricks",
            ),
            (
                "a: { files: { t: t }, schema_refresh: off }",
                "catalogs.a: \"schema_refresh\" is not one of files, max_downtime",
            ),
            ("a: { files: {} }", "catalogs.a.files has no tables"),
            ("a: { postgres: 'mysql://u@h/d' }", "catalogs.a.postgres: its URL must start with postgres://"),
            ("a: { postgres: 'postgres://h/d' }", "catalogs.a.postgres: it has no user"),
            ("a: { postgres: 'postgres://u@h' }", "catalogs.a.postgres: it has no database"),
            (
                "a: { postgres: 'postgres://u@h/d?x=1' }",
                "catalogs.a.postgres: its URL has \"x\", and takes only sslmode and sslrootcert",
            ),
            ("a: { postgres: { host: h } }", "catalogs.a.postgres.user is missing"),
            (
                "a: { postgres: { host: h, user: u, database: d, pass: p } }",
                "catalogs.a.postgres: \"pass\" is not one of host, port, database, user, password, sslmode, sslrootcert",
            ),
            ("a: { n6k: 'http://h' }", "catalogs.a.n6k: an n6k url starts with n6k:// or n6ks://"),
        ] {
            assert_eq!(one(text).err().as_deref(), Some(error), "{text}");
        }
        for (text, error) in [
            ("{}", "it has no catalogs"),
            ("catalogs: {}", "it has no catalogs"),
            ("a: { files: { t: t } }", "\"a\" is not one of auth, sources, catalogs"),
        ] {
            assert_eq!(all(text).err().as_deref(), Some(error), "{text}");
        }
        assert!(
            all("catalogs:\n  a: { n6k: 'n6k://h' }\n  a: { n6k: 'n6k://h' }").err().unwrap().contains("duplicate")
        );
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
