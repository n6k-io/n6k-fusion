//! Connections to Postgres, and the errors they report.

use std::collections::HashMap;
use std::error::Error;
use std::io::ErrorKind as ErrorKindOfIo;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use n6k_fusion_common::net::BlockNetworks;
use n6k_fusion_common::outage::Outage;
use n6k_fusion_protocol::provider::{Error as ProviderError, ErrorKind};
use native_tls::{Certificate, TlsConnector};
use postgres_native_tls::{MakeTlsConnector, TlsStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::timeout;
use tokio_postgres::error::{DbError, SqlState};
use tokio_postgres::{Client, Config, Connection, Socket};

type Result<T> = std::result::Result<T, ProviderError>;

/// With its causes, which `tokio_postgres` does not display.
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

pub fn postgres_error(e: tokio_postgres::Error) -> ProviderError {
    if is_lost(&e) {
        log::warn!(target: "n6k_fusion", "a connection to Postgres was lost: {}", with_causes(&e));
        return ProviderError::new(ErrorKind::Down, UNREACHABLE);
    }
    let Some(db) = e.as_db_error() else {
        return ProviderError::new(ErrorKind::Other, format!("postgres: {}", with_causes(&e)));
    };
    ProviderError::new(kind(db.code().code()), said(db))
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
/// How long a connection of the pool is waited for before Postgres is asked whether it is there: those that have one may
/// wait for a server that is gone.
const SUSPECT: Duration = Duration::from_secs(2);
/// How long it is waited for at the most.
const WAITS: Duration = Duration::from_secs(30);
/// How many reads outside a transaction run at once.
const POOLED: usize = 10;

/// Reads outside a transaction share a pool. A transaction has a connection to itself, closed when it
/// ends: Postgres rolls back whatever was not committed.
pub struct Connector {
    /// As `in_connection_string` gives them.
    params: HashMap<String, String>,
    places: Arc<Semaphore>,
    idle: Arc<Mutex<Vec<Client>>>,
    pub outage: Arc<Outage>,
}

/// One that goes back to the pool once it is dropped, unless it is retired.
pub struct Pooled {
    client: Option<Client>,
    idle: Arc<Mutex<Vec<Client>>>,
    _place: OwnedSemaphorePermit,
}

impl std::ops::Deref for Pooled {
    type Target = Client;

    fn deref(&self) -> &Client {
        self.client.as_ref().expect("there until it is retired or dropped")
    }
}

impl Pooled {
    /// It is not used again: what it runs is cancelled.
    pub fn retire(&mut self, connector: &Connector) {
        if let Some(client) = self.client.take() {
            connector.cancel(&client);
        }
    }
}

impl Drop for Pooled {
    fn drop(&mut self) {
        if let Some(client) = self.client.take().filter(|client| !client.is_closed()) {
            self.idle.lock().expect("idle lock poisoned").push(client);
        }
    }
}

impl Connector {
    /// `params` are `host`, `port`, `user`, `pass`, `db`, `sslmode` and `sslrootcert`.
    /// Outside `block`, at the address `host` resolves to now: later connections do not resolve it again.
    pub async fn connect(params: HashMap<String, String>, block: &BlockNetworks) -> Result<Self> {
        let param = |name: &str| params.get(name).map_or("?", String::as_str);
        let outage = Outage::new(format!("Postgres database {} at {}:{}", param("db"), param("host"), param("port")));
        let cannot = |why: String| ProviderError::new(ErrorKind::Other, format!("cannot connect to postgres: {why}"));
        let pinned = match (block.is_empty(), params.get("host")) {
            (false, Some(host)) => {
                let port = params.get("port").map_or(Ok(5432), |port| port.parse());
                let port = port.map_err(|_| cannot(format!("port {:?}", param("port"))))?;
                Some(block.resolve(host, port).await.map_err(cannot)?[0].ip())
            }
            _ => None,
        };
        let params = in_connection_string(params, pinned);
        let connector =
            Self { params, places: Arc::new(Semaphore::new(POOLED)), idle: Arc::default(), outage: Arc::new(outage) };
        let sslmode = connector.params.get("sslmode").map_or(SSLMODE, String::as_str);
        let (client, connection) = connect_direct(&connector.params, POOL).await?.map_err(cannot_connect(sslmode))?;
        tokio::spawn(connection);
        connector.idle.lock().expect("idle lock poisoned").push(client);
        connector.outage.end();
        Ok(connector)
    }

    fn noted<T, E: Error + 'static>(&self, connected: std::result::Result<T, E>) -> Result<T> {
        match connected {
            Ok(connected) => {
                self.outage.end();
                Ok(connected)
            }
            Err(error) => Err(match refused_as_full(&error) {
                Some(said) => ProviderError::new(ErrorKind::Other, format!("postgres: {}", said.message())),
                None => self.outage.begin(UNREACHABLE, with_causes(&error)),
            }),
        }
    }

    /// Whether Postgres is there, by a connection of its own.
    async fn probe(&self) -> Result<()> {
        self.listening("n6k-fusion probe").await.map(drop)
    }

    pub async fn connect_pooled(&self) -> Result<Pooled> {
        self.connect_in(self.place().await?).await
    }

    /// One of the pool's, which others may all have.
    pub async fn place(&self) -> Result<OwnedSemaphorePermit> {
        if self.outage.down().is_some() {
            self.probe().await?;
        }
        let place = || Arc::clone(&self.places).acquire_owned();
        let place = match timeout(SUSPECT, place()).await {
            Ok(place) => place,
            Err(_) => {
                self.probe().await?;
                let waited = timeout(WAITS, place()).await;
                let said = "too many reads wait for a connection to Postgres";
                waited.map_err(|_| ProviderError::new(ErrorKind::Other, said))?
            }
        };
        Ok(place.expect("it is never closed"))
    }

    pub async fn connect_in(&self, place: OwnedSemaphorePermit) -> Result<Pooled> {
        let idle = || self.idle.lock().expect("idle lock poisoned").pop();
        while let Some(client) = idle() {
            if !client.is_closed() {
                return Ok(Pooled { client: Some(client), idle: Arc::clone(&self.idle), _place: place });
            }
        }
        let client = self.connect_dedicated(POOL).await?;
        Ok(Pooled { client: Some(client), idle: Arc::clone(&self.idle), _place: place })
    }

    /// One that closes once it is dropped.
    pub async fn connect_dedicated(&self, name: &str) -> Result<Client> {
        let (client, connection) = self.listening(name).await?;
        tokio::spawn(connection);
        Ok(client)
    }

    /// One that its caller drives, and so hears what Postgres notifies it of.
    pub async fn listening(&self, name: &str) -> Result<(Client, Connection<Socket, TlsStream<Socket>>)> {
        let connecting = connect_direct(&self.params, name).await?;
        self.noted(connecting)
    }

    /// Asks Postgres to stop what `client` runs, which it otherwise notices only between statements.
    pub fn cancel(&self, client: &Client) {
        let (token, params) = (client.cancel_token(), self.params.clone());
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        runtime.spawn(async move {
            if let Ok(tls) = tls(&params).await {
                let _ = token.cancel_query(tls).await;
            }
        });
    }
}

/// What the connections of the pool are called at the server.
const POOL: &str = "n6k-fusion";

/// `params` with `host`, `user` and `db` quoted, and `host` at `pinned`, as they go into a connection string.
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

/// A connection, by `params` as `in_connection_string` gives them. The outer error is of its settings.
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
    Ok(config.connect(tls(params).await?).await)
}

async fn tls(params: &HashMap<String, String>) -> Result<MakeTlsConnector> {
    let mode = params.get("sslmode").map_or(SSLMODE, String::as_str);
    let mut tls = TlsConnector::builder();
    if let Some(path) = params.get("sslrootcert") {
        let held = tokio::fs::read(path).await.map_err(cannot_connect(mode))?;
        let of_pem = Certificate::stack_from_pem(&held).ok().filter(|all| !all.is_empty());
        let all = of_pem.map_or_else(|| Certificate::from_der(&held).map(|one| vec![one]), Ok);
        for certificate in all.map_err(cannot_connect(mode))? {
            tls.add_root_certificate(certificate);
        }
    }
    tls.danger_accept_invalid_hostnames(mode != "verify-full");
    tls.danger_accept_invalid_certs(!["verify-full", "verify-ca"].contains(&mode));
    Ok(MakeTlsConnector::new(tls.build().map_err(cannot_connect(mode))?))
}

/// As a value in a connection string.
fn quoted(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// Which a connection is made with when none is given.
const SSLMODE: &str = "verify-full";

fn cannot_connect<E: Error + 'static>(sslmode: &str) -> impl Fn(E) -> ProviderError + '_ {
    move |e| {
        let why = format!("cannot connect to postgres (sslmode={sslmode}): {}", with_causes(&e));
        ProviderError::new(ErrorKind::Other, why)
    }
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
