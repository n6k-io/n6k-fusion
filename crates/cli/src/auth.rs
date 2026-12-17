use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use jsonwebtoken::jwk::{JwkSet, PublicKeyUse};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use n6k_fusion_core::context::Context;
use n6k_fusion_core::datafusion_common::ScalarValue;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use subtle::ConstantTimeEq;
use tokio::sync::Mutex;
use tracing::{debug, warn};

/// Not those of a shared secret: an issuer's keys are public.
const ALGORITHMS: [Algorithm; 9] = [
    Algorithm::RS256,
    Algorithm::RS384,
    Algorithm::RS512,
    Algorithm::PS256,
    Algorithm::PS384,
    Algorithm::PS512,
    Algorithm::ES256,
    Algorithm::ES384,
    Algorithm::EdDSA,
];
const ANSWERS: Duration = Duration::from_secs(10);
/// How soon keys are asked for again, for a token that names one there is not.
const KEYS_LAST: Duration = Duration::from_secs(10);
const KEYS_ARE_OLD: Duration = Duration::from_secs(3600);

pub enum Auth {
    None,
    ApiKey(String),
    Oidc(Oidc),
}

#[derive(Debug, PartialEq)]
pub enum Refused {
    Unauthorized,
    /// It cannot be told who the client is.
    Broken,
}

impl Auth {
    pub fn mode(&self) -> &'static str {
        match self {
            Self::None => "none",
            Self::ApiKey(_) => "api_key",
            Self::Oidc(_) => "oidc",
        }
    }

    /// Reads what it takes to tell who a client is.
    pub async fn ready(&self) -> Result<(), String> {
        match self {
            Self::None | Self::ApiKey(_) => Ok(()),
            Self::Oidc(oidc) => {
                let keys = oidc.keys(None).await.map_err(|e| format!("the issuer's keys could not be read: {e}"))?;
                if keys.keys.is_empty() { Err("the issuer has no keys".to_owned()) } else { Ok(()) }
            }
        }
    }

    /// Who the client is, by its token.
    pub async fn context(&self, token: &str) -> Result<Context, Refused> {
        match self {
            Self::None => Ok(Context::default()),
            Self::ApiKey(key) if bool::from(key.as_bytes().ct_eq(token.as_bytes())) => Ok(Context::default()),
            Self::ApiKey(_) => Err(Refused::Unauthorized),
            Self::Oidc(oidc) => oidc.context(token).await,
        }
    }
}

pub struct Oidc {
    issuer: String,
    audience: String,
    http: reqwest::Client,
    keys: Mutex<Option<(Arc<JwkSet>, Instant)>>,
}

#[derive(Deserialize)]
struct Discovered {
    issuer: String,
    jwks_uri: String,
}

impl Oidc {
    pub fn new(issuer: String, audience: String) -> Result<Self, String> {
        let http = reqwest::Client::builder().timeout(ANSWERS).build().map_err(|e| e.to_string())?;
        Ok(Self { issuer, audience, http, keys: Mutex::default() })
    }

    async fn get<T: DeserializeOwned>(&self, url: &str) -> Result<T, String> {
        let answer = self.http.get(url).send().await.and_then(reqwest::Response::error_for_status);
        answer.map_err(|e| e.to_string())?.json().await.map_err(|e| e.to_string())
    }

    async fn fetched(&self) -> Result<JwkSet, String> {
        let url = format!("{}/.well-known/openid-configuration", self.issuer.trim_end_matches('/'));
        let found: Discovered = self.get(&url).await?;
        if found.issuer != self.issuer {
            return Err(format!("{url} is of the issuer {:?}, not {:?}", found.issuer, self.issuer));
        }
        self.get(&found.jwks_uri).await
    }

    /// The issuer's keys: with `kid`, if it has that one.
    async fn keys(&self, kid: Option<&str>) -> Result<Arc<JwkSet>, String> {
        let mut held = self.keys.lock().await;
        if let Some((keys, since)) = &*held {
            let has = kid.is_none_or(|kid| keys.find(kid).is_some());
            if since.elapsed() < if has { KEYS_ARE_OLD } else { KEYS_LAST } {
                return Ok(Arc::clone(keys));
            }
        }
        match (self.fetched().await, &mut *held) {
            (Ok(keys), held) => {
                let keys = Arc::new(keys);
                *held = Some((Arc::clone(&keys), Instant::now()));
                Ok(keys)
            }
            (Err(why), Some((keys, since))) => {
                warn!("the issuer's keys could not be read again: {why}");
                *since = Instant::now();
                Ok(Arc::clone(keys))
            }
            (Err(why), None) => Err(why),
        }
    }

    async fn context(&self, token: &str) -> Result<Context, Refused> {
        let unauthorized = |why: &dyn std::fmt::Display| {
            debug!("a token was refused: {why}");
            Refused::Unauthorized
        };
        let header = decode_header(token).map_err(|e| unauthorized(&e))?;
        if !ALGORITHMS.contains(&header.alg) {
            return Err(unauthorized(&"its algorithm is not allowed"));
        }
        let keys = self.keys(header.kid.as_deref()).await.map_err(|why| {
            warn!("no client can sign in: the issuer's keys could not be read: {why}");
            Refused::Broken
        })?;
        let mut validation = Validation::new(header.alg);
        validation.set_audience(&[&self.audience]);
        validation.set_issuer(&[&self.issuer]);
        validation.set_required_spec_claims(&["exp", "aud", "iss"]);
        validation.validate_nbf = true;
        let signs = keys.keys.iter().filter(|key| {
            let named = header.kid.is_none() || key.common.key_id == header.kid;
            named && key.common.public_key_use != Some(PublicKeyUse::Encryption)
        });
        let mut refused = unauthorized(&"the issuer has no such key");
        for key in signs {
            let decoded =
                DecodingKey::from_jwk(key).and_then(|key| decode::<Map<String, Value>>(token, &key, &validation));
            match decoded {
                Ok(decoded) => return Ok(Arc::new(scalars(decoded.claims))),
                Err(why) => refused = unauthorized(&why),
            }
        }
        Err(refused)
    }
}

/// The claims that a grant can read.
fn scalars(claims: Map<String, Value>) -> BTreeMap<String, ScalarValue> {
    let scalars = claims.into_iter().filter_map(|(name, value)| {
        let value = match value {
            Value::String(text) => ScalarValue::Utf8(Some(text)),
            Value::Bool(is) => ScalarValue::Boolean(Some(is)),
            Value::Number(number) => match number.as_i64() {
                Some(number) => ScalarValue::Int64(Some(number)),
                None => ScalarValue::Float64(Some(number.as_f64()?)),
            },
            _ => return None,
        };
        Some((name, value))
    });
    scalars.collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claims() {
        let claims = serde_json::json!({ "sub": "ann", "n": 7, "x": 1.5, "ok": true, "none": null, "roles": ["a"] });
        let Value::Object(claims) = claims else { unreachable!() };
        let expected = [
            ("n", ScalarValue::Int64(Some(7))),
            ("ok", ScalarValue::Boolean(Some(true))),
            ("sub", ScalarValue::Utf8(Some("ann".to_owned()))),
            ("x", ScalarValue::Float64(Some(1.5))),
        ];
        assert_eq!(scalars(claims), expected.map(|(name, value)| (name.to_owned(), value)).into());
    }

    #[tokio::test]
    async fn api_key() {
        let auth = Auth::ApiKey("key".to_owned());
        assert!(auth.context("key").await.is_ok());
        for token in ["", "ke", "keys", "Key"] {
            assert_eq!(auth.context(token).await.err(), Some(Refused::Unauthorized));
        }
    }
}
