use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::path::Path;
use std::time::{Duration, Instant};
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use n6k_fusion_common::grants::Given;
use n6k_fusion_sql::Filter;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};
use url::Url;

use crate::auth::{Oidc, Rejected, scalars};
use crate::catalogs::{self, Givens};
use crate::config::Config;

const ANSWERS: Duration = Duration::from_secs(10);
const AUTHORIZATION_CODE: &str = "authorization_code";
/// Without a port: any is taken, as RFC 8252 says an issuer is to for 127.0.0.1.
const REDIRECT: &str = "http://127.0.0.1/_n6k/callback";
/// What the issuer refuses device sign-in with when the client may not use it, rather than when it is wrong.
/// The access token last signed in with, kept in the .env file and taken while the issuer still would.
const SAVED: &str = "N6K_FUSION_OIDC_ACCESS_TOKEN";
/// What `SAVED` is made again from once it expires.
const SAVED_REFRESH: &str = "N6K_FUSION_OIDC_REFRESH_TOKEN";
const NOT_FOR_THIS_CLIENT: [&str; 2] = ["unauthorized_client", "unsupported_grant_type"];
/// How long a browser sign-in may take.
const SIGN_IN: Duration = Duration::from_secs(300);
const WIDTH: usize = 80;
const DEVICE_CODE: &str = "urn:ietf:params:oauth:grant-type:device_code";
const SCOPES: [&str; 3] = ["openid", "email", "offline_access"];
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

/// What the issuer offers a CLI, the client to create there, and what to give next.
pub async fn report(issuer: &str, redirect: Option<&str>) -> Result<String, String> {
    let found = discovered(issuer).await?;
    let device = found.device_authorization_endpoint.is_some();
    // Without a list, the specification's default holds, which has it.
    let codes = found.grant_types_supported.is_empty()
        || found.grant_types_supported.iter().any(|grant| grant == AUTHORIZATION_CODE);
    let pkce = found.code_challenge_methods_supported.iter().any(|method| method == "S256");
    let browser = found.authorization_endpoint.is_some() && codes;
    let browser_is = match (browser, pkce) {
        (false, _) => "no",
        (true, true) => "yes, with PKCE",
        (true, false) => "yes, without PKCE",
    };
    let mut out = String::new();
    let _ = writeln!(out, "Issuer\n  {}\n", found.issuer);
    let _ = writeln!(out, "Sign-in a CLI can use");
    let device_is = if device { "yes" } else { "no" };
    let _ = writeln!(out, "  device    {device_is:<16} prints a URL and code; sign in from any browser");
    let _ = writeln!(out, "  browser   {browser_is:<16} prints a URL to open; needs a redirect the client allows\n");
    let _ = writeln!(out, "Claims it names (an issuer may add claims it does not list)");
    if found.claims_supported.is_empty() {
        let _ = writeln!(out, "  none listed");
    }
    for line in wrapped(&found.claims_supported, WIDTH - 2) {
        let _ = writeln!(out, "  {line}");
    }
    if !device && !browser {
        let _ = writeln!(out, "\nNext\n  This issuer offers no sign-in a CLI can use.");
        return Ok(out);
    }
    let grants = match (device, browser) {
        (true, true) => format!("device code, and {}", code_grant(pkce)),
        (true, false) => "device code".to_owned(),
        (false, _) => code_grant(pkce),
    };
    let _ = writeln!(out, "\nNext: create a client in the OIDC provider");
    let _ = writeln!(out, "  type:          public (no secret)");
    let _ = writeln!(out, "  grant types:   {grants}");
    if browser {
        let _ = match redirect {
            Some(redirect) => writeln!(out, "  redirect URI:  {redirect}"),
            None => writeln!(out, "  redirect URI:  {REDIRECT} (any port)"),
        };
    }
    let _ = writeln!(out, "  audience:      tokens must carry the aud the server will be given (--oidc-audience)");
    if let Some(endpoint) = &found.registration_endpoint {
        let _ = writeln!(out, "  by API:        the provider also registers clients at {endpoint}");
    }
    let _ = writeln!(out, "Then: n6k-fusion oidc login --oidc-issuer-url {} --oidc-client-id <id>", found.issuer);
    Ok(out)
}

fn code_grant(pkce: bool) -> String {
    if pkce { "authorization code with PKCE".to_owned() } else { "authorization code".to_owned() }
}

/// `words`, two spaces apart, in lines no longer than `width` unless one word is.
fn wrapped(words: &[String], width: usize) -> Vec<String> {
    joined(words, "  ", width)
}

/// `words`, one space apart, in lines no longer than `width` unless one word is.
fn spaced(words: &[String], width: usize) -> Vec<String> {
    joined(words, " ", width)
}

fn joined(words: &[String], between: &str, width: usize) -> Vec<String> {
    let mut lines: Vec<String> = Vec::new();
    for word in words {
        match lines.last_mut() {
            Some(line) if line.len() + between.len() + word.len() <= width => {
                line.push_str(between);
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
pub struct Tokens {
    pub access_token: String,
    pub refresh_token: Option<String>,
}

/// Tokens from signing in, and where to refresh them.
pub struct SignedIn {
    pub tokens: Tokens,
    pub token_endpoint: String,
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

/// What `token`'s claims are. Of `audience`, also why the server would refuse the token.
pub async fn signed_in(
    issuer: &str,
    token: &str,
    audience: Option<&str>,
    config: Option<&Config>,
) -> Result<(String, Option<String>), String> {
    let checker = Oidc::new(issuer.to_owned(), String::new())?;
    let claims = checker.verified(token, false).await.map_err(|rejected| match rejected {
        Rejected::Token(why) => format!("the issuer's token is not one the server would take: {why}"),
        Rejected::Keys(why) => format!("the issuer's keys could not be read: {why}"),
    })?;
    let audiences = audiences(&claims);
    let refusal = match audience {
        None => None,
        Some(audience) if !audiences.iter().any(|aud| aud == audience) => {
            Some(format!("its aud is {audiences:?}, not {audience:?}"))
        }
        Some(audience) => match Oidc::new(issuer.to_owned(), audience.to_owned())?.verified(token, true).await {
            Ok(_) => None,
            Err(Rejected::Token(why) | Rejected::Keys(why)) => Some(why),
        },
    };
    let config = match config {
        Some(config) => Some((config, catalogs::given(config).await)),
        None => None,
    };
    Ok((told(claims, &audiences, audience, refusal.as_deref(), config), refusal))
}

/// Tokens of `client`, signed in for, then saved to `env_file`.
pub async fn login(issuer: &str, client: &str, redirect: Option<&str>, env_file: &Path) -> Result<SignedIn, String> {
    let signed_in = new_token(issuer, client, redirect).await?;
    save(env_file, &signed_in.tokens)?;
    Ok(signed_in)
}

/// The saved token of `client` while the issuer still would take it, else one refreshed from the saved refresh token,
/// then saved.
pub async fn saved_token(issuer: &str, client: &str, env_file: &Path) -> Result<String, String> {
    let checker = Oidc::new(issuer.to_owned(), String::new())?;
    if let Some(token) = saved(&checker, client).await {
        return Ok(token);
    }
    let signed_out = || "not signed in: run n6k-fusion oidc login".to_owned();
    let refresh = std::env::var(SAVED_REFRESH).ok().filter(|token| !token.is_empty()).ok_or_else(signed_out)?;
    let found = discovered(issuer).await?;
    let token_endpoint = found.token_endpoint.as_deref().ok_or("this issuer names no token_endpoint")?;
    let form = [("grant_type", "refresh_token"), ("refresh_token", refresh.as_str()), ("client_id", client)];
    let tokens: Tokens = match posted(&http()?, token_endpoint, &form).await? {
        Ok(tokens) => tokens,
        Err(refusal) => return Err(format!("{}: {}", refused(client, "refresh", &refusal), signed_out())),
    };
    save(env_file, &tokens)?;
    Ok(tokens.access_token)
}

fn save(env_file: &Path, tokens: &Tokens) -> Result<(), String> {
    let mut saved = vec![(SAVED, tokens.access_token.as_str())];
    saved.extend(tokens.refresh_token.as_deref().map(|refresh| (SAVED_REFRESH, refresh)));
    saving(env_file, &saved)?;
    let names: Vec<&str> = saved.iter().map(|(name, _)| *name).collect();
    eprintln!("Saved to {}: {}", env_file.display(), names.join(", "));
    Ok(())
}

/// The saved token, if the issuer still would take it, of `client`.
async fn saved(checker: &Oidc, client: &str) -> Option<String> {
    let token = std::env::var(SAVED).ok().filter(|token| !token.is_empty())?;
    let claims = checker.verified(&token, false).await.ok()?;
    if claims.get("azp").is_some_and(|azp| azp != client) {
        return None;
    }
    let now = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |since| since.as_secs());
    let left = claims.get("exp").and_then(Value::as_u64).unwrap_or(now).saturating_sub(now);
    eprintln!("Using the saved {SAVED}, good for {left}s more");
    Some(token)
}

/// `env_file` with each of `saved` set, and its other lines as they were.
fn saving(env_file: &Path, saved: &[(&str, &str)]) -> Result<(), String> {
    let was = match std::fs::read_to_string(env_file) {
        Ok(text) => text,
        Err(why) if why.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(why) => return Err(format!("{}: {why}", env_file.display())),
    };
    let prefixes: Vec<String> = saved.iter().map(|(name, _)| format!("{name}=")).collect();
    let mut text: String = was
        .lines()
        .filter(|line| !prefixes.iter().any(|prefix| line.starts_with(prefix)))
        .map(|line| format!("{line}\n"))
        .collect();
    for (name, value) in saved {
        text.push_str(&format!("{name}={value}\n"));
    }
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(env_file).map_err(|e| format!("{}: {e}", env_file.display()))?;
    std::io::Write::write_all(&mut file, text.as_bytes()).map_err(|e| format!("{}: {e}", env_file.display()))
}

/// A token from signing in, by the device flow unless the issuer has none or refuses it to the client, else in a
/// browser by way of `redirect`.
async fn new_token(issuer: &str, client: &str, redirect: Option<&str>) -> Result<SignedIn, String> {
    let found = discovered(issuer).await?;
    let token_endpoint = found.token_endpoint.as_deref().ok_or("this issuer names no token_endpoint")?;
    let scopes = SCOPES
        .iter()
        .filter(|scope| found.scopes_supported.is_empty() || found.scopes_supported.iter().any(|s| s == *scope));
    let scope = scopes.copied().collect::<Vec<_>>().join(" ");
    let pkce = Pkce::new(found.code_challenge_methods_supported.iter().any(|method| method == "S256"))?;
    let http = http()?;
    let by_device = match &found.device_authorization_endpoint {
        None => None,
        Some(device) => match by_device(&http, device, token_endpoint, client, &scope, &pkce).await? {
            Ok(token) => Some(token),
            Err(refusal)
                if NOT_FOR_THIS_CLIENT.contains(&refusal.error.as_str()) && found.authorization_endpoint.is_some() =>
            {
                eprintln!("{}; signing in in a browser instead", refused(client, "device", &refusal));
                None
            }
            Err(refusal) => return Err(refused(client, "device", &refusal)),
        },
    };
    let tokens = match by_device {
        Some(tokens) => tokens,
        None => {
            let authorize =
                found.authorization_endpoint.as_deref().ok_or("this issuer has no sign-in a CLI can use")?;
            let redirect = Url::parse(redirect.unwrap_or(REDIRECT)).map_err(|e| format!("--oidc-redirect-uri: {e}"))?;
            in_browser(&http, authorize, token_endpoint, client, &scope, &pkce, redirect).await?
        }
    };
    Ok(SignedIn { tokens, token_endpoint: token_endpoint.to_owned() })
}

fn audiences(claims: &Map<String, Value>) -> Vec<String> {
    match claims.get("aud") {
        Some(Value::String(one)) => vec![one.clone()],
        Some(Value::Array(all)) => all.iter().filter_map(|aud| aud.as_str().map(str::to_owned)).collect(),
        _ => Vec::new(),
    }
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
) -> Result<Result<Tokens, Refusal>, String> {
    let mut form = vec![("client_id", client), ("scope", scope)];
    form.extend(pkce.challenge());
    let started: Started = match posted(http, device, &form).await? {
        Ok(started) => started,
        Err(refusal) => return Ok(Err(refusal)),
    };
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
            Ok(tokens) => return Ok(Ok(tokens)),
            Err(refusal) if refusal.error == "authorization_pending" => {}
            Err(refusal) if refusal.error == "slow_down" => every += Duration::from_secs(SLOWER),
            Err(refusal) => return Err(refused(client, "device", &refusal)),
        }
    }
}

/// The authorization code flow, its redirect caught where `redirect` reaches this machine, in plain HTTP. A redirect
/// to 127.0.0.1 or localhost without a port is caught on any free one.
async fn in_browser(
    http: &reqwest::Client,
    authorize: &str,
    token_endpoint: &str,
    client: &str,
    scope: &str,
    pkce: &Pkce,
    mut redirect: Url,
) -> Result<Tokens, String> {
    let host = redirect.host_str().ok_or("--oidc-redirect-uri has no host")?.to_owned();
    let loopback = ["127.0.0.1", "localhost", "[::1]"].contains(&host.as_str());
    let port = match (redirect.port(), loopback) {
        (Some(port), _) => port,
        (None, true) => 0,
        (None, false) => redirect.port_or_known_default().ok_or("--oidc-redirect-uri has no port")?,
    };
    let on = match (loopback, host.as_str()) {
        (true, "[::1]") => format!("[::1]:{port}"),
        (true, _) => format!("127.0.0.1:{port}"),
        (false, _) => format!("0.0.0.0:{port}"),
    };
    let listener = TcpListener::bind(&on).await.map_err(|e| format!("cannot listen for the redirect on {on}: {e}"))?;
    if port == 0 {
        let taken = listener.local_addr().map_err(|e| e.to_string())?.port();
        redirect.set_port(Some(taken)).map_err(|()| "--oidc-redirect-uri cannot take a port")?;
    }
    let state = random()?;
    let mut asked = vec![
        ("response_type", "code"),
        ("client_id", client),
        ("redirect_uri", redirect.as_str()),
        ("scope", scope),
        ("state", &state),
    ];
    asked.extend(pkce.challenge());
    let mut at = Url::parse(authorize).map_err(|e| format!("{authorize}: {e}"))?;
    at.query_pairs_mut().extend_pairs(&asked);
    eprintln!("Sign in at {at}");
    let answered = timeout(SIGN_IN, redirected(&listener, redirect.path()))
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
    let mut form = vec![
        ("grant_type", "authorization_code"),
        ("code", &code),
        ("redirect_uri", redirect.as_str()),
        ("client_id", client),
    ];
    form.extend(pkce.verifier());
    posted(http, token_endpoint, &form).await?.map_err(|refusal| refused(client, "browser", &refusal))
}

/// The query of the first request to `path`, answered with a page that says to go back to the terminal.
async fn redirected(listener: &TcpListener, path: &str) -> Result<Vec<(String, String)>, String> {
    loop {
        let (mut stream, _) = listener.accept().await.map_err(|e| e.to_string())?;
        let mut head = vec![0; 8192];
        let read = stream.read(&mut head).await.map_err(|e| e.to_string())?;
        let head = String::from_utf8_lossy(&head[..read]);
        let target = head.lines().next().and_then(|line| line.split(' ').nth(1)).unwrap_or_default();
        let url = Url::parse(&format!("http://127.0.0.1{target}")).map_err(|e| e.to_string())?;
        if url.path() != path {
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

fn told(
    claims: Map<String, Value>,
    audiences: &[String],
    audience: Option<&str>,
    refusal: Option<&str>,
    config: Option<(&Config, Givens)>,
) -> String {
    let usable = scalars(claims.clone());
    let widest = usable.keys().map(String::len).max().unwrap_or(0);
    let mut out = String::new();
    let _ = writeln!(out, "Signed in\n\nClaims perms can use, as $name");
    for name in usable.keys() {
        let _ = writeln!(out, "  {name:<widest$} = {}", shown(&claims[name]));
    }
    let unusable: Vec<String> = claims.keys().filter(|name| !usable.contains_key(*name)).cloned().collect();
    let _ = writeln!(out, "\nClaims perms cannot use (not text, a number or a boolean)");
    if unusable.is_empty() {
        let _ = writeln!(out, "  none");
    }
    for line in wrapped(&unusable, WIDTH - 2) {
        let _ = writeln!(out, "  {line}");
    }
    let _ = writeln!(out, "\nAudience (aud)");
    if audiences.is_empty() {
        let _ = writeln!(out, "  none");
    }
    for line in wrapped(audiences, WIDTH - 2) {
        let _ = writeln!(out, "  {line}");
    }
    let mut next = Vec::new();
    match (audience, refusal) {
        _ if audiences.is_empty() => next.push(
            "The token has no aud, which the server requires: have the issuer add one for this client, then run \
             again with --oidc-audience <aud>."
                .to_owned(),
        ),
        (None, _) => next.push(
            "Run again with --oidc-audience <aud>, one of those above; the server takes the same. If none is the \
             audience the server should have, have the issuer add it for this client."
                .to_owned(),
        ),
        (Some(audience), None) => {
            let _ = writeln!(out, "\nThe server takes this token, with --oidc-audience {audience}.");
        }
        (Some(audience), Some(why)) => {
            let _ = writeln!(out, "\nThe server would refuse this token: {why}.");
            next.push(if audiences.iter().any(|aud| aud == audience) {
                "Fix that at the issuer, then run again.".to_owned()
            } else {
                format!(
                    "Give one of the audiences above as --oidc-audience, and the server the same, or have the issuer \
                     add {audience:?} to this client's tokens."
                )
            });
        }
    }
    match config {
        Some((config, given)) => next.extend(perms_told(&mut out, &claims, &usable, config, &given)),
        None => next.push(
            "Use the claims above as $name in perms.yml (`n6k-fusion schema perms` describes it), then run again \
             with --connections <file> --perms <file>."
                .to_owned(),
        ),
    }
    if !next.is_empty() {
        let _ = writeln!(out, "\nNext");
        for (i, step) in next.iter().enumerate() {
            let words: Vec<String> = step.split(' ').map(str::to_owned).collect();
            for (j, line) in spaced(&words, WIDTH - 5).iter().enumerate() {
                let _ = writeln!(out, "  {} {line}", if j == 0 { format!("{}.", i + 1) } else { "  ".to_owned() });
            }
        }
    }
    out
}

/// Each verb of each table and RPC granted, its filter and check with the user's claims in them.
fn granted_told(out: &mut String, given: &[Given], usable: &BTreeMap<String, rmpv::Value>) -> std::fmt::Result {
    let bound = |sql: &str| match Filter::read_generic(sql) {
        Ok(filter) => filter.shown(|name| usable.get(name).and_then(literal)),
        Err(_) => sql.to_owned(),
    };
    let names: Vec<String> = given.iter().map(|of| format!("{}.{}", of.schema, of.name)).collect();
    let widest = names.iter().map(String::len).max().unwrap_or(0);
    if given.is_empty() {
        writeln!(out, "    nothing is granted")?;
    }
    for (of, name) in given.iter().zip(&names) {
        for (verb, filter, check) in &of.verbs {
            let mut line = format!("    {name:<widest$}   {verb:<6}");
            let reaches = matches!(*verb, "select" | "update" | "delete");
            if let Some(filter) = filter.as_deref().filter(|_| reaches) {
                line.push_str(&format!("  WHERE {}", bound(filter)));
            }
            let writes = *verb == "insert" || (*verb == "update" && check != filter);
            if let Some(check) = check.as_deref().filter(|_| writes) {
                line.push_str(&format!("  CHECK {}", bound(check)));
            }
            writeln!(out, "{}", line.trim_end())?;
        }
    }
    Ok(())
}

/// `value` as SQL text, where it is text, a number or a boolean.
fn literal(value: &rmpv::Value) -> Option<String> {
    Some(match value {
        rmpv::Value::String(text) => format!("'{}'", text.as_str()?.replace('\'', "''")),
        rmpv::Value::Boolean(is) => is.to_string(),
        rmpv::Value::Integer(number) => number.to_string(),
        rmpv::Value::F64(number) => number.to_string(),
        _ => return None,
    })
}

fn shown(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// The claims each catalog's grants read, against the token's; and the next steps, if any catalog is not served.
fn perms_told(
    out: &mut String,
    claims: &Map<String, Value>,
    usable: &BTreeMap<String, rmpv::Value>,
    config: &Config,
    given: &Givens,
) -> Vec<String> {
    let mut read: BTreeMap<&str, Result<BTreeSet<String>, String>> = BTreeMap::new();
    for (catalog, granted) in config {
        let filters = granted.grants.iter().flat_map(|grant| &grant.verbs).flat_map(|verb| [&verb.filter, &verb.check]);
        let names = filters.flatten().try_fold(BTreeSet::new(), |mut names, sql| {
            let filter = Filter::read_generic(sql).map_err(|e| format!("filter {sql:?}: {e}"))?;
            names.extend(filter.names().map(str::to_owned));
            Ok::<_, String>(names)
        });
        read.insert(catalog, names);
    }
    let all: BTreeSet<&String> = read.values().flatten().flatten().collect();
    let widest = all.iter().map(|name| name.len()).max().unwrap_or(0);
    let _ = writeln!(out, "\nClaims perms.yml reads");
    if all.is_empty() {
        let _ = writeln!(out, "  none: it grants every user the same");
    }
    for name in &all {
        let _ = match (usable.contains_key(*name), claims.get(*name)) {
            (true, Some(value)) => writeln!(out, "  {name:<widest$} = {}", shown(value)),
            (false, Some(_)) => writeln!(out, "  {name:<widest$}   not usable: not text, a number or a boolean"),
            (_, None) => writeln!(out, "  {name:<widest$}   not in the token"),
        };
    }
    let widest = read.keys().map(|name| name.len()).max().unwrap_or(0);
    let _ = writeln!(out, "\nCatalogs, for this user");
    let mut lacking = BTreeSet::new();
    for (catalog, names) in &read {
        let _ = match names {
            Err(why) => writeln!(out, "  {catalog:<widest$}   not served: {why}"),
            Ok(names) => {
                let missing: Vec<String> =
                    names.iter().filter(|name| !usable.contains_key(*name)).map(|name| format!("${name}")).collect();
                lacking.extend(missing.iter().cloned());
                match (missing.is_empty(), given.get(*catalog)) {
                    (false, _) => writeln!(out, "  {catalog:<widest$}   not served: no usable {}", missing.join(", ")),
                    (true, Some(Err(why))) => writeln!(out, "  {catalog:<widest$}   cannot be opened: {why}"),
                    (true, Some(Ok(given))) => {
                        let _ = writeln!(out, "  {catalog:<widest$}   served");
                        granted_told(out, given, usable)
                    }
                    (true, None) => writeln!(out, "  {catalog:<widest$}   served"),
                }
            }
        };
    }
    if lacking.is_empty() {
        return Vec::new();
    }
    let lacking: Vec<String> = lacking.into_iter().collect();
    vec![format!(
        "If this user is to be served those catalogs, have the issuer put {} in this client's tokens as text, a \
         number or a boolean, or change perms.yml.",
        lacking.join(", ")
    )]
}
