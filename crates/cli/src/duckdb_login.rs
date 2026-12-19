use std::io::Write;
use std::process::{Command, Stdio};

use url::Url;

use crate::login::SignedIn;

/// Where n6kd installs its extensions from.
const REPO: &str = "https://n6k-duckdb.t3.tigrisfiles.io";

/// Stores the login in the user's own DuckDB, as the n6k_refresh secret that n6kd auth login stores: an ATTACH of
/// `server` then mints its tokens from it.
pub fn store(server: &str, client: &str, signed_in: &SignedIn) -> Result<String, String> {
    let refresh = signed_in
        .tokens
        .refresh_token
        .as_deref()
        .ok_or("the issuer returned no refresh token, so DuckDB cannot keep the login")?;
    let url = Url::parse(server).map_err(|e| format!("{server}: {e}"))?;
    let host = url.host_str().ok_or_else(|| format!("{server} has no host"))?;
    let scope = match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    };
    let name: String =
        format!("n6kd_login_{scope}").chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '_' }).collect();
    let sql = format!(
        "INSTALL n6k_client FROM {};\nLOAD n6k_client;\nCREATE OR REPLACE PERSISTENT SECRET \"{name}\" (TYPE n6k_refresh, \
         REFRESH_TOKEN {}, TOKEN_ENDPOINT {}, CLIENT_ID {}, SCOPE {});\n",
        quoted(REPO),
        quoted(refresh),
        quoted(&signed_in.token_endpoint),
        quoted(client),
        quoted(&scope),
    );
    let mut duckdb = Command::new("duckdb")
        .args(["-unsigned", "-bail"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound => {
                "duckdb not found on PATH: install DuckDB, or leave out --duckdb".to_owned()
            }
            _ => format!("duckdb: {e}"),
        })?;
    duckdb.stdin.take().ok_or("duckdb: no stdin")?.write_all(sql.as_bytes()).map_err(|e| format!("duckdb: {e}"))?;
    let done = duckdb.wait_with_output().map_err(|e| format!("duckdb: {e}"))?;
    if !done.status.success() {
        return Err(format!("duckdb: {}", String::from_utf8_lossy(&done.stderr).trim()));
    }
    Ok(format!("Stored the DuckDB secret {name} for {scope}"))
}

fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}
