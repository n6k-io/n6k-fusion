use std::fmt::Write;
use std::path::Path;
use std::time::Duration;

use n6k_fusion_crossing::frame::OP_CATALOG_LIST;
use n6k_fusion_protocol::provider::Provider;
use n6k_fusion_provider_n6k::{N6kProvider, Remote, WebSocket};
use reqwest::StatusCode;
use serde::Deserialize;
use url::Url;

use crate::{catalogs, login};

const ANSWERS: Duration = Duration::from_secs(10);

#[derive(Deserialize)]
struct Mode {
    mode: String,
    /// Where it serves pg wire, if it does.
    pg_port: Option<u16>,
}

#[derive(Deserialize)]
struct Resource {
    authorization_servers: Vec<String>,
    client_id: Option<String>,
}

/// `server` as an n6k URL: as given, or of a bare host:port, n6k:// for loopback and n6ks:// otherwise.
pub fn n6k_url(server: &str) -> String {
    if server.contains("://") {
        return server.to_owned();
    }
    let host = server.rsplit_once(':').map_or(server, |(host, _)| host);
    let loopback = ["localhost", "127.0.0.1", "[::1]"].contains(&host);
    format!("{}://{server}", if loopback { "n6k" } else { "n6ks" })
}

/// Where `server`, an n6k URL, answers HTTP.
fn http_of(server: &str) -> Result<Url, String> {
    let schemes = [("n6k://", "http://"), ("n6ks://", "https://"), ("ws://", "http://"), ("wss://", "https://")];
    let (scheme, http) = schemes
        .iter()
        .find(|(scheme, _)| server.starts_with(scheme))
        .ok_or("the server starts with n6k:// or n6ks://")?;
    let mut url = Url::parse(&format!("{http}{}", &server[scheme.len()..])).map_err(|e| format!("--server: {e}"))?;
    url.set_path("");
    url.set_query(None);
    Ok(url)
}

async fn got<T: for<'de> Deserialize<'de>>(http: &reqwest::Client, url: &Url) -> Result<Option<T>, String> {
    let answer = http.get(url.clone()).send().await.map_err(|e| format!("{url}: {e}"))?;
    if answer.status() == StatusCode::NOT_FOUND {
        return Ok(None);
    }
    let answer = answer.error_for_status().map_err(|e| format!("{url}: {e}"))?;
    answer.json().await.map(Some).map_err(|e| format!("{url}: {e}"))
}

/// The issuer and public client that `server`, an n6k URL, has its users sign in with.
pub async fn signs_in_with(server: &str) -> Result<(String, String), String> {
    let base = http_of(server)?;
    let http = reqwest::Client::builder().timeout(ANSWERS).build().map_err(|e| e.to_string())?;
    resource(&http, &base).await
}

async fn resource(http: &reqwest::Client, base: &Url) -> Result<(String, String), String> {
    let at = base.join(".well-known/oauth-protected-resource").map_err(|e| e.to_string())?;
    let resource: Resource = got(http, &at).await?.ok_or_else(|| {
        format!("{at}: not found: the server publishes no sign-in details; it is to be started with --oidc-client-id")
    })?;
    let issuer = resource.authorization_servers.first().ok_or_else(|| format!("{at} names no authorization server"))?;
    let client = resource.client_id.ok_or_else(|| format!("{at} names no client_id"))?;
    Ok((issuer.clone(), client))
}

/// What `server` serves this user: with the saved token of the client its `.well-known` name, each catalog it lists for them, and their tables.
pub async fn connected(server: &str, api_key: Option<&str>, env_file: &Path) -> Result<String, String> {
    let base = http_of(server)?;
    let http = reqwest::Client::builder().timeout(ANSWERS).build().map_err(|e| e.to_string())?;
    let at = base.join(".well-known/n6k-auth").map_err(|e| e.to_string())?;
    let mode: Mode = got(&http, &at).await?.ok_or_else(|| format!("{at}: not found: is --server an n6k server?"))?;
    let (token, how) = match mode.mode.as_str() {
        "none" => (String::new(), "with no sign-in".to_owned()),
        "api_key" => {
            let key = api_key.ok_or("the server takes an API key: give --api-key")?;
            (key.to_owned(), "with the API key".to_owned())
        }
        "oidc" => {
            let (issuer, client) = resource(&http, &base).await?;
            (login::saved_token(&issuer, &client, env_file).await?, format!("signed in at {issuer} as client {client}"))
        }
        other => return Err(format!("{at}: the server's auth is {other:?}, which this does not know")),
    };
    let remote = Remote::new(WebSocket::new(server)?, &token);
    let socket = remote.connect().await.map_err(|e| format!("{server}: {e}"))?;
    let (headers, _) = socket.request(0, OP_CATALOG_LIST, Vec::new()).await.map_err(|e| format!("{server}: {e}"))?;
    let names: Vec<String> = headers.iter().flat_map(|header| header.strings("catalogs")).collect();
    let mut out = String::new();
    let _ = writeln!(out, "Server\n  {server}, {how}\n");
    let _ = writeln!(out, "Catalogs it serves this user");
    if names.is_empty() {
        let _ = writeln!(out, "  none");
    }
    for name in &names {
        let opened = match N6kProvider::open(&remote, name).await {
            Ok(provider) => {
                provider.set_grants(catalogs::everything()).await.map(|_| provider).map_err(|e| e.to_string())
            }
            Err(why) => Err(why.to_string()),
        };
        match opened {
            Ok(provider) => catalogs::describe(&mut out, name, &provider),
            Err(why) => {
                let _ = writeln!(out, "{name}\n  cannot be opened: {why}");
            }
        }
    }
    Ok(out)
}

/// How psql connects to `server`, an n6k URL: at its pg wire port, signing in with its issuer if it has one.
pub async fn psql_of(server: &str) -> Result<String, String> {
    let base = http_of(server)?;
    let http = reqwest::Client::builder().timeout(ANSWERS).build().map_err(|e| e.to_string())?;
    let at = base.join(".well-known/n6k-auth").map_err(|e| e.to_string())?;
    let mode: Mode = got(&http, &at).await?.ok_or_else(|| format!("{at}: not found: is --server an n6k server?"))?;
    let port = mode.pg_port.ok_or_else(|| format!("{server} serves no pg wire: it is to be started with --pg-addr"))?;
    let host = base.host_str().ok_or_else(|| format!("{server} names no host"))?;
    let signs_in = match mode.mode.as_str() {
        "oidc" => Some(resource(&http, &base).await?),
        _ => None,
    };
    Ok(connection_string(host, port, signs_in.as_ref()))
}

fn connection_string(host: &str, port: u16, signs_in: Option<&(String, String)>) -> String {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let mut told = format!("host={host} port={port} dbname=n6k");
    if let Some((issuer, client)) = signs_in {
        let _ = write!(told, " oauth_issuer={issuer} oauth_client_id={client}");
    }
    told
}

#[cfg(test)]
mod tests {
    use super::connection_string;

    #[test]
    fn connection_strings() {
        assert_eq!(connection_string("db.example.com", 5432, None), "host=db.example.com port=5432 dbname=n6k");
        assert_eq!(connection_string("[::1]", 5432, None), "host=::1 port=5432 dbname=n6k");
        let signs_in = ("https://issuer.example.com".to_owned(), "cli".to_owned());
        assert_eq!(
            connection_string("h", 1, Some(&signs_in)),
            "host=h port=1 dbname=n6k oauth_issuer=https://issuer.example.com oauth_client_id=cli"
        );
    }
}
