use std::collections::HashMap;

use n6k_fusion_common::net::BlockNetworks;
use n6k_fusion_common::probe::{self, Failed, Failure, Found};
use tokio_postgres::Client;
use tokio_postgres::error::SqlState;

use crate::connector::{connect_direct, in_connection_string, with_causes};

const SEARCH: &str = r#"SELECT n.nspname, c.relname, c.relkind IN ('v', 'm') FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p', 'f', 'v', 'm') AND NOT c.relispartition
  AND n.nspname NOT IN ('pg_catalog', 'information_schema') AND n.nspname NOT LIKE 'pg\_toast%'
  AND c.relname LIKE $1 AND ($2::text IS NULL OR n.nspname = $2)
ORDER BY n.nspname COLLATE "C", c.relname COLLATE "C" LIMIT $3"#;

/// Connects as `PostgresProvider::connect` would, and asks it one thing.
pub async fn check(params: HashMap<String, String>, block: &BlockNetworks) -> Result<(), Failed> {
    probe::within(async {
        let client = connected(params, block).await?;
        client.simple_query("SELECT 1").await.map(drop).map_err(failed)
    })
    .await
}

/// Each table and view whose name is `like`, of `schema` or of any, as `schema.name`: those the user may not read too.
pub async fn search(
    params: HashMap<String, String>,
    block: &BlockNetworks,
    like: &str,
    limit: usize,
    schema: Option<&str>,
) -> Result<Vec<(Found, String)>, Failed> {
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let rows = probe::within(async {
        let client = connected(params, block).await?;
        client.query(SEARCH, &[&like, &schema, &limit]).await.map_err(failed)
    })
    .await?;
    let found = rows.iter().map(|row| {
        let kind = if row.get::<_, bool>(2) { Found::View } else { Found::Table };
        (kind, format!("{}.{}", row.get::<_, String>(0), row.get::<_, String>(1)))
    });
    Ok(found.collect())
}

async fn connected(params: HashMap<String, String>, block: &BlockNetworks) -> Result<Client, Failed> {
    let pinned = match (block.is_empty(), params.get("host")) {
        (false, Some(host)) => {
            let port = params.get("port").map_or(Ok(5432), |port| port.parse());
            let port = port.map_err(|_| (Failure::Other, format!("port {:?}", params["port"])))?;
            Some(probe::resolve(block, host, port).await?[0].ip())
        }
        _ => None,
    };
    let params = in_connection_string(params, pinned);
    let connecting = connect_direct(&params, "n6k-fusion check").await.map_err(|e| (Failure::Other, e.to_string()))?;
    let (client, connection) = connecting.map_err(failed)?;
    tokio::spawn(connection);
    Ok(client)
}

fn failed(error: tokio_postgres::Error) -> Failed {
    let kind = match error.code() {
        Some(code) if [SqlState::INVALID_PASSWORD, SqlState::INVALID_AUTHORIZATION_SPECIFICATION].contains(code) => {
            Failure::Auth
        }
        Some(code) if *code == SqlState::INVALID_CATALOG_NAME => Failure::NotFound,
        Some(_) => Failure::Other,
        None => Failure::Unreachable,
    };
    (kind, with_causes(&error))
}
