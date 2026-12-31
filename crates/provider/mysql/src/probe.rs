use mysql_async::prelude::Queryable;
use mysql_async::{Conn, DriverError, Error};
use n6k_fusion_common::net::BlockNetworks;
use n6k_fusion_common::probe::{self, Failed, Failure, Found};

use crate::types::SYSTEM;
use crate::{options, parsed};

/// Connects as `MySqlProvider::connect` would, and asks it one thing.
pub async fn check(url: &str, block: &BlockNetworks) -> Result<(), Failed> {
    probe::within(async {
        let mut conn = connected(url, block).await?;
        conn.query_drop("SELECT 1").await.map_err(failed)?;
        conn.disconnect().await.map_err(failed)
    })
    .await
}

/// Each table and view the user may see whose name is `like`, of `schema` or of any, as `schema.name`.
pub async fn search(
    url: &str,
    block: &BlockNetworks,
    like: &str,
    limit: usize,
    schema: Option<&str>,
) -> Result<Vec<(Found, String)>, Failed> {
    let exact = |of: &str| format!("CONVERT({of} USING utf8mb4) COLLATE utf8mb4_0900_bin");
    let (schemas, names) = (exact("TABLE_SCHEMA"), exact("TABLE_NAME"));
    let sql = format!(
        "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE = 'VIEW' FROM information_schema.TABLES \
         WHERE TABLE_SCHEMA NOT IN ({SYSTEM}) AND {names} LIKE ? ESCAPE '\\' AND (? IS NULL OR {schemas} = ?) \
         ORDER BY {schemas}, {names} LIMIT ?"
    );
    let limit = u64::try_from(limit).unwrap_or(u64::MAX);
    let rows: Vec<(String, String, bool)> = probe::within(async {
        let mut conn = connected(url, block).await?;
        let rows = conn.exec(sql, (like, schema, schema, limit)).await.map_err(failed)?;
        conn.disconnect().await.map_err(failed)?;
        Ok(rows)
    })
    .await?;
    let found = rows
        .into_iter()
        .map(|(schema, name, is_view)| (if is_view { Found::View } else { Found::Table }, format!("{schema}.{name}")));
    Ok(found.collect())
}

async fn connected(url: &str, block: &BlockNetworks) -> Result<Conn, Failed> {
    let opts = parsed(url).map_err(|why| (Failure::Other, why))?;
    let found = match block.is_empty() {
        true => None,
        false => Some(probe::resolve(block, opts.ip_or_hostname(), opts.tcp_port()).await?),
    };
    Conn::new(options(opts, found)).await.map_err(failed)
}

fn failed(error: Error) -> Failed {
    let kind = match &error {
        Error::Server(said) => match said.code {
            // Of a user, of a database, and of one that signs in another way.
            1045 | 1044 | 1698 => Failure::Auth,
            1049 => Failure::NotFound,
            _ => Failure::Other,
        },
        Error::Driver(DriverError::UnknownAuthPlugin { .. }) => Failure::Auth,
        Error::Io(_) => Failure::Unreachable,
        _ => Failure::Other,
    };
    (kind, error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unsupported_auth_plugin_is_auth() {
        let error = DriverError::UnknownAuthPlugin { name: "sha256_password".into() };
        let (kind, _) = failed(error.into());
        assert_eq!(kind.as_str(), "auth");
    }
}
