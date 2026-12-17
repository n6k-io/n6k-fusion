//! Connections to Postgres, and the errors they report.

use std::collections::HashMap;
use std::error::Error;
use std::time::Duration;

use datafusion::error::{DataFusionError, Result};
use datafusion_table_providers::sql::db_connection_pool::dbconnection::postgresconn::PostgresConnection;
use datafusion_table_providers::sql::db_connection_pool::postgrespool::PostgresConnectionPool;
use datafusion_table_providers::util::secrets::to_secret_map;
use n6k_fusion_core::error::{ErrorKind, ProviderError};
use native_tls::{Certificate, TlsConnector};
use postgres_native_tls::{MakeTlsConnector, TlsStream};
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Config, Connection, Socket};

/// With its causes, which neither `tokio_postgres` nor the pool displays.
fn with_causes(error: &(dyn Error + 'static)) -> String {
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

pub fn postgres_error(e: tokio_postgres::Error) -> DataFusionError {
    let said = e.as_db_error().map_or_else(|| with_causes(&e), |db| db.message().to_owned());
    DataFusionError::External(Box::new(ProviderError {
        kind: kind(e.code().map(SqlState::code)),
        message: format!("postgres: {said}"),
    }))
}

fn kind(sqlstate: Option<&str>) -> ErrorKind {
    match sqlstate.and_then(|code| code.get(..2)) {
        Some("23") => ErrorKind::Constraint,
        Some("40") => ErrorKind::Transaction,
        _ => ErrorKind::Other,
    }
}

const KEEPALIVE: Duration = Duration::from_secs(30);
const CONNECTS: Duration = Duration::from_secs(10);

/// Reads outside a transaction share a pool. A transaction has a connection to itself, closed when it
/// ends: Postgres rolls back whatever was not committed.
pub struct Connector {
    params: HashMap<String, String>,
    pool: PostgresConnectionPool,
}

impl Connector {
    /// `params` are the pool's: `host`, `port`, `user`, `pass`, `db`, `sslmode`, `sslrootcert`.
    pub async fn connect(mut params: HashMap<String, String>) -> Result<Self> {
        for name in ["host", "user", "db"] {
            if let Some(value) = params.get_mut(name) {
                *value = quoted(value);
            }
        }
        let pool = PostgresConnectionPool::new(to_secret_map(params.clone())).await.map_err(cannot_connect)?;
        Ok(Self { params, pool })
    }

    pub async fn connect_pooled(&self) -> Result<PostgresConnection> {
        self.pool.connect_direct().await.map_err(cannot_connect)
    }

    /// The provider connects only through a pool: one of one, which goes when its connection does.
    pub async fn connect_dedicated(&self) -> Result<PostgresConnection> {
        let mut params = self.params.clone();
        params.insert("connection_pool_size".to_owned(), "1".to_owned());
        let pool = PostgresConnectionPool::new(to_secret_map(params)).await.map_err(cannot_connect)?;
        pool.connect_direct().await.map_err(cannot_connect)
    }

    /// One that its caller drives, and so hears what Postgres notifies it of.
    pub async fn listening(&self) -> Result<(Client, Connection<Socket, TlsStream<Socket>>)> {
        let param = |name: &str| self.params.get(name).map(String::as_str);
        let mode = param("sslmode").unwrap_or("verify-full");
        let asked = match mode {
            "disable" | "prefer" => mode,
            _ => "require",
        };
        let mut config = format!("sslmode={asked}");
        for (name, key) in [("host", "host"), ("port", "port"), ("user", "user"), ("db", "dbname")] {
            config.extend(param(name).map(|value| format!(" {key}={value}")));
        }
        let mut config: Config = config.parse().map_err(cannot_connect)?;
        config.keepalives_idle(KEEPALIVE).connect_timeout(CONNECTS).application_name("n6k-fusion schema changes");
        if let Some(password) = param("pass") {
            config.password(password);
        }
        let mut tls = TlsConnector::builder();
        if let Some(path) = param("sslrootcert") {
            let held = tokio::fs::read(path).await.map_err(cannot_connect)?;
            let of_pem = Certificate::stack_from_pem(&held).ok().filter(|all| !all.is_empty());
            let all = of_pem.map_or_else(|| Certificate::from_der(&held).map(|one| vec![one]), Ok);
            for certificate in all.map_err(cannot_connect)? {
                tls.add_root_certificate(certificate);
            }
        }
        tls.danger_accept_invalid_hostnames(mode != "verify-full");
        tls.danger_accept_invalid_certs(!["verify-full", "verify-ca"].contains(&mode));
        let tls = MakeTlsConnector::new(tls.build().map_err(cannot_connect)?);
        config.connect(tls).await.map_err(cannot_connect)
    }
}

/// As a value in a connection string.
fn quoted(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}

fn cannot_connect(e: impl Error + 'static) -> DataFusionError {
    DataFusionError::Execution(format!("cannot connect to postgres: {}", with_causes(&e)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds_of_sqlstates() {
        assert_eq!(kind(Some("23505")), ErrorKind::Constraint);
        assert_eq!(kind(Some("40001")), ErrorKind::Transaction);
        assert_eq!(kind(Some("22012")), ErrorKind::Other);
        assert_eq!(kind(None), ErrorKind::Other);
    }
}
