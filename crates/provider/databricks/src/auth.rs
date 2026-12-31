use std::sync::Arc;
use std::time::{Duration, Instant};

use n6k_fusion_protocol::provider::{Error, ErrorKind};
use reqwest::Client;
use reqwest::header::CONTENT_TYPE;
use serde_json::Value;
use tokio::sync::Mutex;
use url::Url;

use crate::client::unreachable;

#[derive(Clone, PartialEq, Eq)]
pub enum Auth {
    Token(String),
    /// A public client has no secret.
    Refresh {
        client_id: String,
        client_secret: Option<String>,
        refresh_token: String,
    },
}

/// Without what is secret.
impl std::fmt::Debug for Auth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Token(_) => f.write_str("Token"),
            Self::Refresh { client_id, .. } => write!(f, "Refresh({client_id})"),
        }
    }
}

struct Held {
    auth: Auth,
    access: Option<(String, Instant)>,
}

pub struct Login {
    http: Client,
    endpoint: Url,
    held: Mutex<Held>,
}

impl Login {
    pub fn new(auth: Auth, http: Client, endpoint: Url) -> Self {
        Self { http, endpoint, held: Mutex::new(Held { auth, access: None }) }
    }

    pub async fn token(self: &Arc<Self>) -> Result<String, Error> {
        let login = Arc::clone(self);
        // Not dropped with who asks: a refresh token may be good for one use, and the next would be lost.
        let asked = tokio::spawn(async move { login.renewed().await });
        asked.await.map_err(|e| Error::new(ErrorKind::Internal, format!("a databricks login ended: {e}")))?
    }

    async fn renewed(&self) -> Result<String, Error> {
        let mut held = self.held.lock().await;
        let Held { auth, access } = &mut *held;
        let (client_id, client_secret, refresh_token) = match auth {
            Auth::Token(token) => return Ok(token.clone()),
            Auth::Refresh { client_id, client_secret, refresh_token } => (client_id, client_secret, refresh_token),
        };
        if let Some((token, until)) = access
            && Instant::now() < *until
        {
            return Ok(token.clone());
        }
        let form = {
            let mut form = url::form_urlencoded::Serializer::new(String::new());
            form.append_pair("grant_type", "refresh_token").append_pair("refresh_token", refresh_token);
            form.append_pair("client_id", client_id);
            if let Some(secret) = client_secret {
                form.append_pair("client_secret", secret);
            }
            form.finish()
        };
        let request = self.http.post(self.endpoint.clone()).timeout(Duration::from_secs(60));
        let request = request.header(CONTENT_TYPE, "application/x-www-form-urlencoded").body(form);
        let response = request.send().await.map_err(unreachable)?;
        let status = response.status();
        let answer: Value = serde_json::from_slice(&response.bytes().await.map_err(unreachable)?).unwrap_or_default();
        if !status.is_success() {
            let why = answer["error"].as_str().unwrap_or_default();
            return Err(Error::new(
                ErrorKind::Upstream,
                match why {
                    "invalid_grant" | "invalid_refresh_token" => {
                        "its login has ended: sign in to Databricks again".to_owned()
                    }
                    _ => format!("databricks refused its login: {status} {why}"),
                },
            ));
        }
        let Some(token) = answer["access_token"].as_str() else {
            return Err(Error::new(ErrorKind::Upstream, "databricks answered its login without a token"));
        };
        if let Some(next) = answer["refresh_token"].as_str() {
            *refresh_token = next.to_owned();
        }
        // Taken again a minute before it runs out.
        let lasts = Duration::from_secs(answer["expires_in"].as_u64().unwrap_or(0).saturating_sub(60));
        *access = Some((token.to_owned(), Instant::now() + lasts));
        Ok(token.to_owned())
    }
}
