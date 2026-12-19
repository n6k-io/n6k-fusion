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
use tracing::warn;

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
/// How soon old keys are asked for again, after that has failed.
const KEYS_RETRY: Duration = Duration::from_secs(60);
/// One that the issuer has revoked is trusted for no longer.
const KEYS_EXPIRE: Duration = Duration::from_secs(24 * 3600);

pub enum Auth {
    None,
    ApiKey(String),
    Oidc(Oidc),
}

#[derive(Debug, PartialEq)]
pub enum Refused {
    /// Why, for the host's log alone.
    Unauthorized(String),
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

    pub fn issuer(&self) -> Option<&str> {
        match self {
            Self::Oidc(oidc) => Some(&oidc.issuer),
            Self::None | Self::ApiKey(_) => None,
        }
    }

    /// Reads what it takes to tell who a client is.
    pub async fn ready(&self) -> Result<(), String> {
        match self {
            Self::None | Self::ApiKey(_) => Ok(()),
            Self::Oidc(oidc) => {
                let keys = oidc
                    .keys(None, Instant::now())
                    .await
                    .map_err(|e| format!("the issuer's keys could not be read: {e}"))?;
                if keys.keys.is_empty() { Err("the issuer has no keys".to_owned()) } else { Ok(()) }
            }
        }
    }

    /// Who the client is, by its token.
    pub async fn context(&self, token: &str) -> Result<Context, Refused> {
        match self {
            Self::None => Ok(Context::default()),
            Self::ApiKey(key) if bool::from(key.as_bytes().ct_eq(token.as_bytes())) => Ok(Context::default()),
            Self::ApiKey(_) => Err(Refused::Unauthorized("it is not the API key".to_owned())),
            Self::Oidc(oidc) => oidc.context(token).await,
        }
    }
}

struct Held {
    keys: Arc<JwkSet>,
    read: Instant,
    /// When they were last asked for, whether or not they could be read.
    tried: Instant,
}

impl Held {
    fn usable(&self, now: Instant) -> Result<Arc<JwkSet>, String> {
        if now.duration_since(self.read) < KEYS_EXPIRE {
            return Ok(Arc::clone(&self.keys));
        }
        Err(format!("those it has were last read over {}h ago", KEYS_EXPIRE.as_secs() / 3600))
    }
}

pub struct Oidc {
    issuer: String,
    audience: String,
    http: reqwest::Client,
    keys: Mutex<Option<Held>>,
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
    async fn keys(&self, kid: Option<&str>, now: Instant) -> Result<Arc<JwkSet>, String> {
        let mut held = self.keys.lock().await;
        if let Some(held) = &*held {
            let has = kid.is_none_or(|kid| held.keys.find(kid).is_some());
            let is_fresh = has && now.duration_since(held.read) < KEYS_ARE_OLD;
            if is_fresh || now.duration_since(held.tried) < if has { KEYS_RETRY } else { KEYS_LAST } {
                return held.usable(now);
            }
        }
        match (self.fetched().await, &mut *held) {
            (Ok(keys), held) => {
                let keys = Arc::new(keys);
                *held = Some(Held { keys: Arc::clone(&keys), read: now, tried: now });
                Ok(keys)
            }
            (Err(why), Some(held)) => {
                warn!("the issuer's keys could not be read again: {why}");
                held.tried = now;
                held.usable(now)
            }
            (Err(why), None) => Err(why),
        }
    }

    async fn context(&self, token: &str) -> Result<Context, Refused> {
        match self.verified(token, true).await {
            Ok(claims) => Ok(Arc::new(scalars(claims))),
            Err(Rejected::Token(why)) => Err(Refused::Unauthorized(why)),
            Err(Rejected::Keys(why)) => {
                warn!("no client can sign in: the issuer's keys could not be read: {why}");
                Err(Refused::Broken)
            }
        }
    }

    /// The claims of `token`, if the issuer signed it, and it is for the audience unless `of_audience` is false.
    pub async fn verified(&self, token: &str, of_audience: bool) -> Result<Map<String, Value>, Rejected> {
        let header = decode_header(token).map_err(|e| Rejected::Token(format!("its header cannot be read: {e}")))?;
        if !ALGORITHMS.contains(&header.alg) {
            return Err(Rejected::Token(format!("its algorithm {:?} is not allowed", header.alg)));
        }
        let keys = self.keys(header.kid.as_deref(), Instant::now()).await.map_err(Rejected::Keys)?;
        let mut validation = Validation::new(header.alg);
        validation.set_issuer(&[&self.issuer]);
        if of_audience {
            validation.set_audience(&[&self.audience]);
            validation.set_required_spec_claims(&["exp", "aud", "iss"]);
        } else {
            validation.validate_aud = false;
            validation.set_required_spec_claims(&["exp", "iss"]);
        }
        validation.validate_nbf = true;
        let signs = keys.keys.iter().filter(|key| {
            let named = header.kid.is_none() || key.common.key_id == header.kid;
            named && key.common.public_key_use != Some(PublicKeyUse::Encryption)
        });
        let mut refused = None;
        for key in signs {
            let decoded =
                DecodingKey::from_jwk(key).and_then(|key| decode::<Map<String, Value>>(token, &key, &validation));
            match decoded {
                Ok(decoded) => return Ok(decoded.claims),
                Err(why) => refused = Some(why.to_string()),
            }
        }
        Err(Rejected::Token(refused.unwrap_or_else(|| match &header.kid {
            Some(kid) => format!("the issuer has no key {kid:?}"),
            None => "the issuer has no key to check it with".to_owned(),
        })))
    }
}

pub enum Rejected {
    Token(String),
    /// The issuer's keys could not be read.
    Keys(String),
}

/// The claims that a grant can read.
pub fn scalars(claims: Map<String, Value>) -> BTreeMap<String, ScalarValue> {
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
    async fn keys_that_cannot_be_read_again() {
        let oidc = Oidc::new("http://127.0.0.1:1".to_owned(), "us".to_owned()).unwrap();
        let start = Instant::now();
        let after = |seconds| start + Duration::from_secs(seconds);
        assert!(oidc.keys(None, start).await.is_err());
        let keys = Arc::new(JwkSet { keys: Vec::new() });
        *oidc.keys.lock().await = Some(Held { keys, read: start, tried: start });
        let tried = async |now| {
            let answer = oidc.keys(None, now).await;
            (answer.is_ok(), oidc.keys.lock().await.as_ref().unwrap().tried)
        };
        const HOUR: u64 = 3600;
        for (now, usable, asked) in [
            (HOUR - 1, true, 0),
            (HOUR, true, HOUR),
            (HOUR + 59, true, HOUR),
            (HOUR + 60, true, HOUR + 60),
            (24 * HOUR - 1, true, 24 * HOUR - 1),
            (24 * HOUR, false, 24 * HOUR - 1),
            (25 * HOUR, false, 25 * HOUR),
        ] {
            assert_eq!(tried(after(now)).await, (usable, after(asked)), "{now}");
        }
    }

    #[tokio::test]
    async fn api_key() {
        let auth = Auth::ApiKey("key".to_owned());
        assert!(auth.context("key").await.is_ok());
        for token in ["", "ke", "keys", "Key"] {
            let refused = Refused::Unauthorized("it is not the API key".to_owned());
            assert_eq!(auth.context(token).await.err(), Some(refused));
        }
    }
}
