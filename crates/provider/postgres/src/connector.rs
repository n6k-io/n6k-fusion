//! Connections to Postgres, and the errors they report.

use std::collections::HashMap;
use std::error::Error;

use datafusion::error::{DataFusionError, Result};
use datafusion_table_providers::sql::db_connection_pool::dbconnection::postgresconn::PostgresConnection;
use datafusion_table_providers::sql::db_connection_pool::postgrespool::PostgresConnectionPool;
use datafusion_table_providers::util::secrets::to_secret_map;
use n6k_fusion_core::error::{ErrorKind, ProviderError};
use tokio_postgres::error::SqlState;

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

/// Reads outside a transaction share a pool. A transaction has a connection to itself, closed when it
/// ends: Postgres rolls back whatever was not committed.
pub struct Connector {
    params: HashMap<String, String>,
    pool: PostgresConnectionPool,
}

impl Connector {
    /// `params` are the pool's: `host`, `port`, `user`, `pass`, `db`, `sslmode`.
    pub async fn connect(params: HashMap<String, String>) -> Result<Self> {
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
