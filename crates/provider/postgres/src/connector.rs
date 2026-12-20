//! Connections to Postgres, and the errors they report.

use std::collections::HashMap;
use std::error::Error;
use std::io::ErrorKind as ErrorKindOfIo;
use std::net::IpAddr;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use datafusion::error::{DataFusionError, Result};
use datafusion_table_providers::sql::db_connection_pool::dbconnection::postgresconn::PostgresConnection;
use datafusion_table_providers::sql::db_connection_pool::postgrespool::PostgresConnectionPool;
use datafusion_table_providers::util::secrets::to_secret_map;
use n6k_fusion_core::error::{ErrorKind, ProviderError};
use n6k_fusion_core::net::BlockNetworks;
use n6k_fusion_core::outage::Outage;
use native_tls::{Certificate, TlsConnector};
use postgres_native_tls::{MakeTlsConnector, TlsStream};
use tokio::time::timeout;
use tokio_postgres::error::{DbError, SqlState};
use tokio_postgres::{Client, Config, Connection, Socket};

/// With its causes, which neither `tokio_postgres` nor the pool displays.
pub fn with_causes(error: &(dyn Error + 'static)) -> String {
    let mut said = error.to_string();
    let mut cause = error.source();
    while let Some(error) = cause {
        let why = error.to_string();
        if !said.contains(&why) {
            said = format!("{said}: {why}");
        }
        cause = error.source();
    }
    said
}

const UNREACHABLE: &str = "its Postgres database cannot be reached";

/// Whether the connection `e` is of has gone, rather than what ran on it been refused.
fn is_lost(e: &tokio_postgres::Error) -> bool {
    let shuts_down = [SqlState::ADMIN_SHUTDOWN, SqlState::CRASH_SHUTDOWN, SqlState::CANNOT_CONNECT_NOW];
    // What cannot be encoded is an `io::Error` too.
    let of_us = |kind| matches!(kind, ErrorKindOfIo::InvalidInput | ErrorKindOfIo::InvalidData);
    let io = e.source().and_then(|source| source.downcast_ref::<std::io::Error>());
    let io = || io.is_some_and(|io| !of_us(io.kind()));
    e.code().map_or_else(|| e.is_closed() || io(), |code| shuts_down.contains(code))
}

/// `error`, if Postgres was reached, and has no more connections to give.
fn refused_as_full<'a>(error: &'a (dyn Error + 'static)) -> Option<&'a tokio_postgres::error::DbError> {
    let mut cause = Some(error);
    while let Some(error) = cause {
        let said = error.downcast_ref::<tokio_postgres::Error>().and_then(tokio_postgres::Error::as_db_error);
        if let Some(said) = said.filter(|said| *said.code() == SqlState::TOO_MANY_CONNECTIONS) {
            return Some(said);
        }
        cause = error.source();
    }
    None
}

pub fn postgres_error(e: tokio_postgres::Error) -> DataFusionError {
    if is_lost(&e) {
        log::warn!(target: "n6k_fusion", "a connection to Postgres was lost: {}", with_causes(&e));
        return ProviderError::of(ErrorKind::Down, UNREACHABLE);
    }
    let Some(db) = e.as_db_error() else {
        return ProviderError::of(ErrorKind::Other, format!("postgres: {}", with_causes(&e)));
    };
    ProviderError::of(kind(db.code().code()), said(db))
}

/// What Postgres said, as Postgres said it.
fn said(db: &DbError) -> String {
    let mut said = format!("postgres said: {} (SQLSTATE {})", db.message(), db.code().code());
    if let Some(hint) = db.hint() {
        said = format!("{said}; hint: {hint}");
    }
    said
}

fn kind(sqlstate: &str) -> ErrorKind {
    match sqlstate.get(..2) {
        Some("23") => ErrorKind::Constraint,
        Some("40") => ErrorKind::Transaction,
        _ => ErrorKind::Upstream,
    }
}

const KEEPALIVE: Duration = Duration::from_secs(30);
const CONNECTS: Duration = Duration::from_secs(10);
/// How long a connection of the pool is waited for before Postgres is asked whether it is there: the pool does not tell
/// that from having none left.
const SUSPECT: Duration = Duration::from_secs(2);

/// Reads outside a transaction share a pool. A transaction has a connection to itself, closed when it
/// ends: Postgres rolls back whatever was not committed.
pub struct Connector {
    params: HashMap<String, String>,
    pool: PostgresConnectionPool,
    pub outage: Arc<Outage>,
}

impl Connector {
    /// `params` are the pool's: `host`, `port`, `user`, `pass`, `db`, `sslmode`, `sslrootcert`.
    /// Outside `block`, at the address `host` resolves to now: later connections do not resolve it again.
    pub async fn connect(params: HashMap<String, String>, block: &BlockNetworks) -> Result<Self> {
        let param = |name: &str| params.get(name).map_or("?", String::as_str);
        let outage = Outage::new(format!("Postgres database {} at {}:{}", param("db"), param("host"), param("port")));
        let pinned = match (block.is_empty(), params.get("host")) {
            (false, Some(host)) => {
                let port = params.get("port").map_or(Ok(5432), |port| port.parse()).map_err(|_| {
                    DataFusionError::Execution(format!("cannot connect to postgres: port {:?}", param("port")))
                })?;
                let found = block.resolve(host, port).await;
                let found =
                    found.map_err(|why| DataFusionError::Execution(format!("cannot connect to postgres: {why}")))?;
                Some(found[0].ip())
            }
            _ => None,
        };
        let params = in_connection_string(params, pinned);
        let sslmode = params.get("sslmode").map_or(SSLMODE, String::as_str);
        let pool = PostgresConnectionPool::new(to_secret_map(params.clone())).await.map_err(cannot_connect(sslmode))?;
        outage.end();
        Ok(Self { params, pool, outage: Arc::new(outage) })
    }

    fn noted<T, E: Error + 'static>(&self, connected: Result<T, E>) -> Result<T> {
        match connected {
            Ok(connected) => {
                self.outage.end();
                Ok(connected)
            }
            Err(error) => Err(match refused_as_full(&error) {
                Some(said) => ProviderError::of(ErrorKind::Other, format!("postgres: {}", said.message())),
                None => self.outage.begin(UNREACHABLE, with_causes(&error)),
            }),
        }
    }

    /// Whether Postgres is there, by a connection of its own.
    async fn probe(&self) -> Result<()> {
        self.listening("n6k-fusion probe").await.map(drop)
    }

    pub async fn connect_pooled(&self) -> Result<PostgresConnection> {
        if self.outage.down().is_some() {
            self.probe().await?;
        }
        let mut connecting = pin!(self.pool.connect_direct());
        let connected = match timeout(SUSPECT, &mut connecting).await {
            Ok(connected) => connected,
            Err(_) => {
                self.probe().await?;
                connecting.await
            }
        };
        match connected {
            // Postgres was there meanwhile.
            Err(error) if with_causes(&error).contains("Timed out in bb8") => {
                self.probe().await?;
                let said = "too many reads wait for a connection to Postgres";
                Err(ProviderError::of(ErrorKind::Other, said))
            }
            connected => self.noted(connected),
        }
    }

    /// The provider connects only through a pool: one of one, which goes when its connection does.
    pub async fn connect_dedicated(&self) -> Result<PostgresConnection> {
        let mut params = self.params.clone();
        params.insert("connection_pool_size".to_owned(), "1".to_owned());
        let pool = self.noted(PostgresConnectionPool::new(to_secret_map(params)).await)?;
        self.noted(pool.connect_direct().await)
    }

    /// One that its caller drives, and so hears what Postgres notifies it of.
    pub async fn listening(&self, name: &str) -> Result<(Client, Connection<Socket, TlsStream<Socket>>)> {
        let connecting = connect_direct(&self.params, name).await?;
        self.noted(connecting)
    }
}

/// `params` with `host`, `user` and `db` quoted, and `host` at `pinned`: the pool and `connect_direct` both put `host`
/// into a connection string as it is.
pub(crate) fn in_connection_string(
    mut params: HashMap<String, String>,
    pinned: Option<IpAddr>,
) -> HashMap<String, String> {
    for name in ["host", "user", "db"] {
        if let Some(value) = params.get_mut(name) {
            *value = quoted(value);
        }
    }
    if let (Some(ip), Some(host)) = (pinned, params.get_mut("host")) {
        *host = format!("{host} hostaddr={ip}");
    }
    params
}

pub(crate) type Direct = std::result::Result<(Client, Connection<Socket, TlsStream<Socket>>), tokio_postgres::Error>;

/// A connection outside the pool, by `params` as `in_connection_string` gives them. The outer error is of its settings.
pub(crate) async fn connect_direct(params: &HashMap<String, String>, name: &str) -> Result<Direct> {
    let param = |name: &str| params.get(name).map(String::as_str);
    let mode = param("sslmode").unwrap_or(SSLMODE);
    let asked = match mode {
        "disable" | "prefer" => mode,
        _ => "require",
    };
    let mut config = format!("sslmode={asked}");
    for (name, key) in [("host", "host"), ("port", "port"), ("user", "user"), ("db", "dbname")] {
        config.extend(param(name).map(|value| format!(" {key}={value}")));
    }
    let mut config: Config = config.parse().map_err(cannot_connect(mode))?;
    config.keepalives_idle(KEEPALIVE).connect_timeout(CONNECTS).application_name(name);
    if let Some(password) = param("pass") {
        config.password(password);
    }
    let mut tls = TlsConnector::builder();
    if let Some(path) = param("sslrootcert") {
        let held = tokio::fs::read(path).await.map_err(cannot_connect(mode))?;
        let of_pem = Certificate::stack_from_pem(&held).ok().filter(|all| !all.is_empty());
        let all = of_pem.map_or_else(|| Certificate::from_der(&held).map(|one| vec![one]), Ok);
        for certificate in all.map_err(cannot_connect(mode))? {
            tls.add_root_certificate(certificate);
        }
    }
    tls.danger_accept_invalid_hostnames(mode != "verify-full");
    tls.danger_accept_invalid_certs(!["verify-full", "verify-ca"].contains(&mode));
    let tls = MakeTlsConnector::new(tls.build().map_err(cannot_connect(mode))?);
    Ok(config.connect(tls).await)
}

/// As a value in a connection string.
fn quoted(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// Which a connection is made with when none is given.
const SSLMODE: &str = "verify-full";

fn cannot_connect<E: Error + 'static>(sslmode: &str) -> impl Fn(E) -> DataFusionError + '_ {
    move |e| DataFusionError::Execution(format!("cannot connect to postgres (sslmode={sslmode}): {}", with_causes(&e)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds_of_sqlstates() {
        assert_eq!(kind("23505"), ErrorKind::Constraint);
        assert_eq!(kind("40001"), ErrorKind::Transaction);
        assert_eq!(kind("22012"), ErrorKind::Upstream);
    }

    #[test]
    fn says_the_sslmode_it_could_not_connect_by() {
        let refused = std::io::Error::other("server does not support TLS");
        let said = cannot_connect("verify-full")(refused).to_string();
        assert!(
            said.contains("cannot connect to postgres (sslmode=verify-full): server does not support TLS"),
            "{said}"
        );
    }
}
