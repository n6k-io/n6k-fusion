use std::fmt::Write;
use std::time::Duration;

use serde::Deserialize;

const ANSWERS: Duration = Duration::from_secs(10);
const AUTHORIZATION_CODE: &str = "authorization_code";
const REDIRECT: &str = "http://127.0.0.1";
const WIDTH: usize = 80;

#[derive(Deserialize)]
struct Discovered {
    issuer: String,
    authorization_endpoint: Option<String>,
    device_authorization_endpoint: Option<String>,
    registration_endpoint: Option<String>,
    #[serde(default)]
    grant_types_supported: Vec<String>,
    #[serde(default)]
    code_challenge_methods_supported: Vec<String>,
    #[serde(default)]
    claims_supported: Vec<String>,
}

async fn discovered(issuer: &str) -> Result<Discovered, String> {
    let http = reqwest::Client::builder().timeout(ANSWERS).build().map_err(|e| e.to_string())?;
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
    let _ = writeln!(out, "  browser   {browser:<16} opens a browser; needs the redirect {REDIRECT}\n");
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
    let _ = writeln!(out, "  1. Register a public client with device sign-in (or the redirect {REDIRECT}),");
    let _ = writeln!(out, "     {at}.");
    let _ = writeln!(out, "  2. Run again with --oidc-client-id <id>.");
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
