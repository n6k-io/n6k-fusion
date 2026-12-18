use std::fmt::Write;
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};

use crate::auth::{Oidc, Rejected, scalars};

const ANSWERS: Duration = Duration::from_secs(10);
const AUTHORIZATION_CODE: &str = "authorization_code";
const REDIRECT: &str = "http://127.0.0.1/_n6k/callback";
const CALLBACK: &str = "/_n6k/callback";
/// How long a browser sign-in may take.
const SIGN_IN: Duration = Duration::from_secs(300);
const WIDTH: usize = 80;
const DEVICE_CODE: &str = "urn:ietf:params:oauth:grant-type:device_code";
const SCOPES: [&str; 2] = ["openid", "email"];
/// How much longer to wait between polls when told to slow down, as RFC 8628 says.
const SLOWER: u64 = 5;

#[derive(Deserialize)]
struct Discovered {
    issuer: String,
    authorization_endpoint: Option<String>,
    device_authorization_endpoint: Option<String>,
    token_endpoint: Option<String>,
    registration_endpoint: Option<String>,
    #[serde(default)]
    scopes_supported: Vec<String>,
    #[serde(default)]
    grant_types_supported: Vec<String>,
    #[serde(default)]
    code_challenge_methods_supported: Vec<String>,
    #[serde(default)]
    claims_supported: Vec<String>,
}

fn http() -> Result<reqwest::Client, String> {
    reqwest::Client::builder().timeout(ANSWERS).build().map_err(|e| e.to_string())
}

async fn discovered(issuer: &str) -> Result<Discovered, String> {
    let http = http()?;
    let url = format!("{}/.well-known/openid-configuration", issuer.trim_end_matches('/'));
    let answer = http.get(&url).send().await.and_then(reqwest::Response::error_for_status);
    let found: Discovered =
        answer.map_err(|e| format!("{url}: {e}"))?.json().await.map_err(|e| format!("{url}: {e}"))?;
    if found.issuer != issuer {
        return Err(format!(
            "{url} is of the issuer {:?}, not {issuer:?}: give that as --oidc-issuer-url",
            found.issuer
        ));
    }
    Ok(found)
}

/// What the issuer offers a CLI, and what to give next.
pub async fn report(issuer: &str) -> Result<String, String> {
    let found = discovered(issuer).await?;
    let device = found.device_authorization_endpoint.is_some();
    // Without a list, the specification's default holds, which has it.
    let codes = found.grant_types_supported.is_empty()
        || found.grant_types_supported.iter().any(|grant| grant == AUTHORIZATION_CODE);
    let pkce = found.code_challenge_methods_supported.iter().any(|method| method == "S256");
    let browser = match (found.authorization_endpoint.is_some() && codes, pkce) {
        (false, _) => "no",
        (true, true) => "yes, with PKCE",
        (true, false) => "yes, without PKCE",
    };
    let mut out = String::new();
    let _ = writeln!(out, "Issuer\n  {}\n", found.issuer);
    let _ = writeln!(out, "Sign-in a CLI can use");
    let device_is = if device { "yes" } else { "no" };
    let _ = writeln!(out, "  device    {device_is:<16} prints a URL and code; sign in from any browser");
    let _ = writeln!(out, "  browser   {browser:<16} prints a URL to open; needs the redirect {REDIRECT}\n");
    let _ = writeln!(out, "Claims it names (an issuer may add claims it does not list)");
    if found.claims_supported.is_empty() {
        let _ = writeln!(out, "  none listed");
    }
    for line in wrapped(&found.claims_supported, WIDTH - 2) {
        let _ = writeln!(out, "  {line}");
    }
    let _ = writeln!(out, "\nClient registration\n  {}\n", found.registration_endpoint.as_deref().unwrap_or("none"));
    let _ = writeln!(out, "Next");
    if !device && browser == "no" {
        let _ = writeln!(out, "  This issuer offers no sign-in a CLI can use.");
        return Ok(out);
    }
    let at = match found.registration_endpoint {
        Some(_) => "in the admin console or at the registration URL above",
        None => "in the issuer's admin console",
    };
    let _ = writeln!(out, "  1. Register a public client that allows device sign-in, or browser sign-in with the");
    let _ = writeln!(out, "     redirect {REDIRECT}, {at}.");
    let _ = writeln!(out, "  2. Run again with --oidc-client-id <id>, and --browser for browser sign-in.");
    Ok(out)
}

/// `words`, two spaces apart, in lines no longer than `width` unless one word is.
fn wrapped(words: &[String], width: usize) -> Vec<String> {
    let mut lines: Vec<String> = Vec::new();
    for word in words {
        match lines.last_mut() {
            Some(line) if line.len() + 2 + word.len() <= width => {
                line.push_str("  ");
                line.push_str(word);
            }
            _ => lines.push(word.clone()),
        }
    }
    lines
}

#[derive(Deserialize)]
struct Started {
    device_code: String,
    user_code: String,
    verification_uri: String,
    verification_uri_complete: Option<String>,
    interval: Option<u64>,
    expires_in: u64,
}

#[derive(Deserialize)]
struct Refusal {
    error: String,
    error_description: Option<String>,
}

#[derive(Deserialize)]
struct Tokens {
    access_token: String,
}

/// The answer to a form posted to `url`, or the OAuth error it answered with.
async fn posted<T: DeserializeOwned>(
    http: &reqwest::Client,
    url: &str,
    form: &[(&str, &str)],
) -> Result<Result<T, Refusal>, String> {
    let body = url::form_urlencoded::Serializer::new(String::new()).extend_pairs(form).finish();
    let answer = http
        .post(url)
        .header("content-type", "application/x-www-form-urlencoded")
        .body(body)
        .send()
        .await
        .map_err(|e| format!("{url}: {e}"))?;
    let status = answer.status();
    let text = answer.text().await.map_err(|e| format!("{url}: {e}"))?;
    if status.is_success() {
        return serde_json::from_str(&text).map(Ok).map_err(|e| format!("{url}: {e}"));
    }
    serde_json::from_str(&text).map(Err).map_err(|_| format!("{url}: {status}"))
}

fn refused(client: &str, how: &str, refusal: &Refusal) -> String {
    let why = match refusal.error.as_str() {
        "invalid_client" => format!("the issuer has no public client {client:?}"),
        "unauthorized_client" => {
            format!("the client {client:?} may not use {how} sign-in: allow it in the issuer's settings of the client")
        }
        "access_denied" => "sign-in was refused".to_owned(),
        "expired_token" => "the code expired before sign-in: run again".to_owned(),
        _ => "the issuer refused".to_owned(),
    };
    match &refusal.error_description {
        Some(description) => format!("{}: {why} ({description})", refusal.error),
        None => format!("{}: {why}", refusal.error),
    }
}

fn random() -> Result<String, String> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|e| e.to_string())?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

/// Signs in, by the device flow unless `browser` or the issuer has none, and tells what the token's claims are.
pub async fn signed_in(issuer: &str, client: &str, browser: bool) -> Result<String, String> {
    let found = discovered(issuer).await?;
    let token_endpoint = found.token_endpoint.as_deref().ok_or("this issuer names no token_endpoint")?;
    let scopes = SCOPES
        .iter()
        .filter(|scope| found.scopes_supported.is_empty() || found.scopes_supported.iter().any(|s| s == *scope));
    let scope = scopes.copied().collect::<Vec<_>>().join(" ");
    let pkce = Pkce::new(found.code_challenge_methods_supported.iter().any(|method| method == "S256"))?;
    let http = http()?;
    let token = match (&found.device_authorization_endpoint, browser) {
        (Some(device), false) => by_device(&http, device, token_endpoint, client, &scope, &pkce).await?,
        _ => {
            let authorize = found.authorization_endpoint.as_deref().ok_or("this issuer has no browser sign-in")?;
            in_browser(&http, authorize, token_endpoint, client, &scope, &pkce).await?
        }
    };
    let claims =
        Oidc::new(issuer.to_owned(), String::new())?.verified(&token, false).await.map_err(
            |rejected| match rejected {
                Rejected::Token(why) => format!("the issuer's token is not one the server would take: {why}"),
                Rejected::Keys(why) => format!("the issuer's keys could not be read: {why}"),
            },
        )?;
    Ok(told(claims))
}

/// `None` where the issuer does not take S256.
struct Pkce(Option<(String, String)>);

impl Pkce {
    fn new(taken: bool) -> Result<Self, String> {
        if !taken {
            return Ok(Self(None));
        }
        let verifier = random()?;
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(&verifier));
        Ok(Self(Some((verifier, challenge))))
    }

    fn challenge(&self) -> Vec<(&str, &str)> {
        self.0
            .iter()
            .flat_map(|(_, challenge)| [("code_challenge", challenge.as_str()), ("code_challenge_method", "S256")])
            .collect()
    }

    fn verifier(&self) -> Vec<(&str, &str)> {
        self.0.iter().map(|(verifier, _)| ("code_verifier", verifier.as_str())).collect()
    }
}

async fn by_device(
    http: &reqwest::Client,
    device: &str,
    token_endpoint: &str,
    client: &str,
    scope: &str,
    pkce: &Pkce,
) -> Result<String, String> {
    let mut form = vec![("client_id", client), ("scope", scope)];
    form.extend(pkce.challenge());
    let started: Started = posted(http, device, &form).await?.map_err(|refusal| refused(client, "device", &refusal))?;
    let at = started.verification_uri_complete.as_deref().unwrap_or(&started.verification_uri);
    eprintln!("Sign in at {at} (code: {})", started.user_code);
    let until = Instant::now() + Duration::from_secs(started.expires_in);
    let mut every = Duration::from_secs(started.interval.unwrap_or(SLOWER));
    let mut form = vec![("grant_type", DEVICE_CODE), ("device_code", &started.device_code), ("client_id", client)];
    form.extend(pkce.verifier());
    loop {
        if Instant::now() > until {
            return Err("the code expired before sign-in: run again".to_owned());
        }
        sleep(every).await;
        match posted::<Tokens>(http, token_endpoint, &form).await? {
            Ok(tokens) => return Ok(tokens.access_token),
            Err(refusal) if refusal.error == "authorization_pending" => {}
            Err(refusal) if refusal.error == "slow_down" => every += Duration::from_secs(SLOWER),
            Err(refusal) => return Err(refused(client, "device", &refusal)),
        }
    }
}

/// The authorization code flow, its redirect caught on a port of 127.0.0.1, which an issuer is to take whatever the
/// port, as RFC 8252 says.
async fn in_browser(
    http: &reqwest::Client,
    authorize: &str,
    token_endpoint: &str,
    client: &str,
    scope: &str,
    pkce: &Pkce,
) -> Result<String, String> {
    let listener =
        TcpListener::bind("127.0.0.1:0").await.map_err(|e| format!("cannot listen for the redirect: {e}"))?;
    let port = listener.local_addr().map_err(|e| e.to_string())?.port();
    let redirect = format!("http://127.0.0.1:{port}{CALLBACK}");
    let state = random()?;
    let mut asked = vec![
        ("response_type", "code"),
        ("client_id", client),
        ("redirect_uri", &redirect),
        ("scope", scope),
        ("state", &state),
    ];
    asked.extend(pkce.challenge());
    let mut at = url::Url::parse(authorize).map_err(|e| format!("{authorize}: {e}"))?;
    at.query_pairs_mut().extend_pairs(&asked);
    eprintln!("Sign in at {at}");
    let answered = timeout(SIGN_IN, redirected(&listener))
        .await
        .map_err(|_| format!("no sign-in came back within {}s: run again", SIGN_IN.as_secs()))??;
    let given = |name: &str| answered.iter().find(|(key, _)| key == name).map(|(_, value)| value.clone());
    if let Some(error) = given("error") {
        return Err(refused(client, "browser", &Refusal { error, error_description: given("error_description") }));
    }
    if given("state").as_deref() != Some(&state) {
        return Err("the redirect's state is not the one sent: run again".to_owned());
    }
    let code = given("code").ok_or("the redirect has no code")?;
    let mut form =
        vec![("grant_type", "authorization_code"), ("code", &code), ("redirect_uri", &redirect), ("client_id", client)];
    form.extend(pkce.verifier());
    let tokens: Tokens =
        posted(http, token_endpoint, &form).await?.map_err(|refusal| refused(client, "browser", &refusal))?;
    Ok(tokens.access_token)
}

/// The query of the first request to `CALLBACK`, answered with a page that says to go back to the terminal.
async fn redirected(listener: &TcpListener) -> Result<Vec<(String, String)>, String> {
    loop {
        let (mut stream, _) = listener.accept().await.map_err(|e| e.to_string())?;
        let mut head = vec![0; 8192];
        let read = stream.read(&mut head).await.map_err(|e| e.to_string())?;
        let head = String::from_utf8_lossy(&head[..read]);
        let target = head.lines().next().and_then(|line| line.split(' ').nth(1)).unwrap_or_default();
        let url = url::Url::parse(&format!("http://127.0.0.1{target}")).map_err(|e| e.to_string())?;
        if url.path() != CALLBACK {
            let _ = stream.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
            continue;
        }
        let page = "Signed in: go back to the terminal.";
        let answer = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{page}",
            page.len()
        );
        let _ = stream.write_all(answer.as_bytes()).await;
        return Ok(url.query_pairs().map(|(key, value)| (key.into_owned(), value.into_owned())).collect());
    }
}

fn told(claims: Map<String, Value>) -> String {
    let usable = scalars(claims.clone());
    let widest = usable.keys().map(String::len).max().unwrap_or(0);
    let mut out = String::new();
    let _ = writeln!(out, "Signed in\n\nClaims perms can use, as $name");
    for name in usable.keys() {
        let value = match &claims[name] {
            Value::String(text) => text.clone(),
            other => other.to_string(),
        };
        let _ = writeln!(out, "  {name:<widest$} = {value}");
    }
    let unusable: Vec<String> = claims.keys().filter(|name| !usable.contains_key(*name)).cloned().collect();
    let _ = writeln!(out, "\nClaims perms cannot use (not text, a number or a boolean)");
    if unusable.is_empty() {
        let _ = writeln!(out, "  none");
    }
    for line in wrapped(&unusable, WIDTH - 2) {
        let _ = writeln!(out, "  {line}");
    }
    let audiences: Vec<String> = match claims.get("aud") {
        Some(Value::String(one)) => vec![one.clone()],
        Some(Value::Array(all)) => all.iter().filter_map(|aud| aud.as_str().map(str::to_owned)).collect(),
        _ => Vec::new(),
    };
    let _ = writeln!(out, "\nAudience (aud)");
    if audiences.is_empty() {
        let _ = writeln!(out, "  none\n\nNext");
        let _ = writeln!(out, "  1. The token has no aud, which the server requires: have the issuer add one for this");
        let _ = writeln!(out, "     client, then run again with --oidc-audience <aud>.");
        return out;
    }
    for line in wrapped(&audiences, WIDTH - 2) {
        let _ = writeln!(out, "  {line}");
    }
    let _ = writeln!(out, "\nNext");
    let _ = writeln!(out, "  1. Run again with --oidc-audience <aud>, one of those above; the server takes the same.");
    let _ =
        writeln!(out, "     If none is the audience the server should have, have the issuer add it for this client.");
    out
}
