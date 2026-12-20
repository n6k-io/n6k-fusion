use std::ops::Range;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use object_store::path::Path;
use object_store::{Error, ObjectMeta, Result};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, RANGE};
use reqwest::{Client, RequestBuilder, StatusCode};
use serde_json::{Value, json};

use crate::origin::Settings;
use crate::remote::{Remote, generic};

const NAME: &str = "Dropbox";

#[derive(Debug)]
pub enum DropboxAuth {
    Token(String),
    Refresh { app_key: String, app_secret: Option<String>, refresh_token: String },
}

impl DropboxAuth {
    /// Each setting the block does not give is taken from its `DROPBOX_` environment variable.
    pub fn of(settings: &Settings) -> Result<Self, String> {
        let given = &settings.dropbox;
        let take = |given: &Option<String>, variable: &str| given.clone().or_else(|| settings.var(variable));
        let refresh_token = take(&given.refresh_token, "DROPBOX_REFRESH_TOKEN");
        let app_key = take(&given.app_key, "DROPBOX_APP_KEY");
        let app_secret = take(&given.app_secret, "DROPBOX_APP_SECRET");
        match (refresh_token, app_key, take(&given.access_token, "DROPBOX_ACCESS_TOKEN")) {
            (Some(refresh_token), Some(app_key), _) => Ok(Self::Refresh { app_key, app_secret, refresh_token }),
            (Some(_), None, _) => Err("a Dropbox refresh token is only of use with its app key: give app_key, or set \
                                       DROPBOX_APP_KEY"
                .to_owned()),
            (None, _, Some(token)) => Ok(Self::Token(token)),
            (None, _, None) => Err("there are no Dropbox credentials: give a dropbox block, or set \
                                    DROPBOX_REFRESH_TOKEN and DROPBOX_APP_KEY, or DROPBOX_ACCESS_TOKEN"
                .to_owned()),
        }
    }
}

const API: &str = "https://api.dropboxapi.com";
const CONTENT: &str = "https://content.dropboxapi.com";

/// A Dropbox's files by their paths in it: `dropbox:///Finance/targets.xlsx`.
#[derive(Debug)]
pub struct Dropbox {
    client: Client,
    auth: DropboxAuth,
    token: Mutex<Option<(String, Instant)>>,
}

impl Dropbox {
    pub fn new(auth: DropboxAuth, client: Client) -> Self {
        Self { client, auth, token: Mutex::new(None) }
    }

    async fn token(&self) -> Result<String> {
        let (app_key, app_secret, refresh_token) = match &self.auth {
            DropboxAuth::Token(token) => return Ok(token.clone()),
            DropboxAuth::Refresh { app_key, app_secret, refresh_token } => (app_key, app_secret, refresh_token),
        };
        if let Some((token, until)) = &*self.token.lock().expect("not poisoned")
            && Instant::now() < *until
        {
            return Ok(token.clone());
        }
        let form = {
            let mut form = url::form_urlencoded::Serializer::new(String::new());
            form.append_pair("grant_type", "refresh_token").append_pair("refresh_token", refresh_token);
            form.append_pair("client_id", app_key);
            if let Some(secret) = app_secret {
                form.append_pair("client_secret", secret);
            }
            form.finish()
        };
        let request = self.client.post(format!("{API}/oauth2/token"));
        let request = request.header(CONTENT_TYPE, "application/x-www-form-urlencoded").body(form);
        let answer = self.json(&Path::default(), request).await?;
        let token = answer["access_token"].as_str().ok_or_else(|| failed("its token answer has no access_token"))?;
        // Taken again a minute before it runs out.
        let lasts = Duration::from_secs(answer["expires_in"].as_u64().unwrap_or(0).saturating_sub(60));
        *self.token.lock().expect("not poisoned") = Some((token.to_owned(), Instant::now() + lasts));
        Ok(token.to_owned())
    }

    async fn call(&self, location: &Path, endpoint: &str, argument: &Value) -> Result<Value> {
        let request = self.client.post(format!("{API}/2/{endpoint}"));
        let request = request.header(AUTHORIZATION, format!("Bearer {}", self.token().await?));
        let request = request.header(CONTENT_TYPE, "application/json").body(argument.to_string());
        self.json(location, request).await
    }

    async fn json(&self, location: &Path, request: RequestBuilder) -> Result<Value> {
        let body = self.sent(location, request).await?;
        serde_json::from_slice(&body).map_err(|e| generic(NAME, e))
    }

    async fn sent(&self, location: &Path, request: RequestBuilder) -> Result<Bytes> {
        let response = request.send().await.map_err(|e| generic(NAME, e))?;
        let status = response.status();
        let body = response.bytes().await.map_err(|e| generic(NAME, e))?;
        if status.is_success() {
            return Ok(body);
        }
        let summary = serde_json::from_slice::<Value>(&body).ok();
        let summary = summary.as_ref().and_then(|v| v["error_summary"].as_str()).unwrap_or_default().to_owned();
        if status == StatusCode::CONFLICT && summary.contains("not_found") {
            return Err(Error::NotFound { path: location.to_string(), source: summary.into() });
        }
        Err(failed(&format!("{location}: {status} {summary}")))
    }
}

fn failed(why: &str) -> Error {
    generic(NAME, std::io::Error::other(why.to_owned()))
}

/// Where Dropbox has `location`: its root is `""`, not `"/"`.
fn path_of(location: &Path) -> String {
    if location.as_ref().is_empty() { String::new() } else { format!("/{location}") }
}

/// A header carries no character outside ASCII.
fn header_json(value: &Value) -> String {
    value.to_string().chars().fold(String::new(), |mut out, c| {
        if c.is_ascii() {
            out.push(c);
        } else {
            let mut units = [0; 2];
            for unit in c.encode_utf16(&mut units) {
                out.push_str(&format!("\\u{unit:04x}"));
            }
        }
        out
    })
}

/// Of a `file` entry; `location` is as it was asked for, since Dropbox paths are of any case.
fn meta(entry: &Value, location: Path) -> Result<ObjectMeta> {
    let size = entry["size"].as_u64().ok_or_else(|| failed(&format!("{location} is not a file")))?;
    let last_modified = entry["server_modified"]
        .as_str()
        .and_then(|at| DateTime::parse_from_rfc3339(at).ok())
        .map_or_else(DateTime::<Utc>::default, |at| at.with_timezone(&Utc));
    Ok(ObjectMeta { location, last_modified, size, e_tag: entry["rev"].as_str().map(str::to_owned), version: None })
}

#[async_trait]
impl Remote for Dropbox {
    const NAME: &'static str = NAME;

    async fn head(&self, location: &Path) -> Result<ObjectMeta> {
        let entry = self.call(location, "files/get_metadata", &json!({ "path": path_of(location) })).await?;
        if entry[".tag"] != "file" {
            return Err(Error::NotFound { path: location.to_string(), source: "it is not a file".into() });
        }
        meta(&entry, location.clone())
    }

    async fn fetch(&self, location: &Path, range: Option<Range<u64>>) -> Result<Bytes> {
        let request = self.client.post(format!("{CONTENT}/2/files/download"));
        let mut request = request
            .header(AUTHORIZATION, format!("Bearer {}", self.token().await?))
            .header("Dropbox-API-Arg", header_json(&json!({ "path": path_of(location) })));
        if let Some(range) = range {
            request = request.header(RANGE, format!("bytes={}-{}", range.start, range.end.saturating_sub(1)));
        }
        self.sent(location, request).await
    }

    async fn list(&self, prefix: &Path, deep: bool) -> Result<(Vec<ObjectMeta>, Vec<Path>)> {
        let asked = json!({ "path": path_of(prefix), "recursive": deep });
        let mut page = match self.call(prefix, "files/list_folder", &asked).await {
            Err(Error::NotFound { .. }) => return Ok((Vec::new(), Vec::new())),
            page => page?,
        };
        let (mut files, mut folders) = (Vec::new(), Vec::new());
        let under = path_of(prefix).len();
        loop {
            for entry in page["entries"].as_array().into_iter().flatten() {
                let Some(display) = entry["path_display"].as_str() else { continue };
                let rest = display.get(under..).unwrap_or_default().trim_start_matches('/');
                let location = prefix.parts().chain(Path::from(rest).parts()).collect::<Path>();
                match entry[".tag"].as_str() {
                    Some("file") => files.push(meta(entry, location)?),
                    Some("folder") if !deep && !rest.is_empty() => folders.push(location),
                    _ => {}
                }
            }
            if page["has_more"] != true {
                return Ok((files, folders));
            }
            page = self.call(prefix, "files/list_folder/continue", &json!({ "cursor": page["cursor"] })).await?;
        }
    }
}
