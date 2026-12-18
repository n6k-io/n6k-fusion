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

use crate::origin::DropboxSettings;
use crate::remote::{Remote, generic};

const NAME: &str = "Dropbox";

#[derive(Debug)]
pub enum DropboxAuth {
    Token(String),
    Refresh { app_key: String, app_secret: Option<String>, refresh_token: String },
}

impl DropboxAuth {
    /// Each setting the block does not give is taken from its `DROPBOX_` environment variable.
    pub fn of(given: &DropboxSettings) -> Result<Self, String> {
        let take = |given: &Option<String>, variable: &str| given.clone().or_else(|| std::env::var(variable).ok());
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

#[derive(Debug)]
pub struct Endpoints {
    pub api: String,
    pub content: String,
}

impl Default for Endpoints {
    fn default() -> Self {
        Self { api: "https://api.dropboxapi.com".to_owned(), content: "https://content.dropboxapi.com".to_owned() }
    }
}

/// A Dropbox's files by their paths in it: `dropbox:///Finance/targets.xlsx`.
#[derive(Debug)]
pub struct Dropbox {
    client: Client,
    auth: DropboxAuth,
    endpoints: Endpoints,
    token: Mutex<Option<(String, Instant)>>,
}

impl Dropbox {
    pub fn new(auth: DropboxAuth) -> Self {
        Self::with_endpoints(auth, Endpoints::default())
    }

    pub fn with_endpoints(auth: DropboxAuth, endpoints: Endpoints) -> Self {
        Self { client: Client::new(), auth, endpoints, token: Mutex::new(None) }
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
        let request = self.client.post(format!("{}/oauth2/token", self.endpoints.api));
        let request = request.header(CONTENT_TYPE, "application/x-www-form-urlencoded").body(form);
        let answer = self.json(&Path::default(), request).await?;
        let token = answer["access_token"].as_str().ok_or_else(|| failed("its token answer has no access_token"))?;
        // Taken again a minute before it runs out.
        let lasts = Duration::from_secs(answer["expires_in"].as_u64().unwrap_or(0).saturating_sub(60));
        *self.token.lock().expect("not poisoned") = Some((token.to_owned(), Instant::now() + lasts));
        Ok(token.to_owned())
    }

    async fn call(&self, location: &Path, endpoint: &str, argument: &Value) -> Result<Value> {
        let request = self.client.post(format!("{}/2/{endpoint}", self.endpoints.api));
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
        let request = self.client.post(format!("{}/2/files/download", self.endpoints.content));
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::Router;
    use axum::body::Bytes as Body;
    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::{IntoResponse, Response};
    use axum::routing::post;
    use futures::TryStreamExt;
    use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt};

    use super::*;
    use crate::remote::ReadOnly;

    const FILES: [(&str, &str); 3] =
        [("/Finance/a.csv", "x,y\n1,2\n"), ("/Finance/Q1/b.csv", "x\n3\n"), ("/c.csv", "z\n")];

    #[derive(Default)]
    struct Mock {
        tokens: AtomicUsize,
    }

    fn found(path: &str) -> Option<(&'static str, &'static str)> {
        FILES.into_iter().find(|(at, _)| at.eq_ignore_ascii_case(path))
    }

    fn entry(path: &str, body: &str) -> Value {
        json!({ ".tag": "file", "path_display": path, "size": body.len(), "server_modified": "2026-01-02T03:04:05Z", "rev": "r1" })
    }

    fn not_found() -> Response {
        (StatusCode::CONFLICT, axum::Json(json!({ "error_summary": "path/not_found/.." }))).into_response()
    }

    fn authorized(headers: &HeaderMap) -> bool {
        headers.get("authorization").is_some_and(|value| value == "Bearer t1")
    }

    async fn token(State(mock): State<Arc<Mock>>, body: Body) -> Response {
        assert!(String::from_utf8_lossy(&body).contains("refresh_token=rt"));
        mock.tokens.fetch_add(1, Ordering::SeqCst);
        axum::Json(json!({ "access_token": "t1", "expires_in": 14400 })).into_response()
    }

    async fn metadata(headers: HeaderMap, body: Body) -> Response {
        assert!(authorized(&headers));
        let asked: Value = serde_json::from_slice(&body).unwrap();
        found(asked["path"].as_str().unwrap())
            .map_or_else(not_found, |(at, body)| axum::Json(entry(at, body)).into_response())
    }

    async fn list(headers: HeaderMap, body: Body) -> Response {
        assert!(authorized(&headers));
        let asked: Value = serde_json::from_slice(&body).unwrap();
        let under = format!("{}/", asked["path"].as_str().unwrap().to_lowercase());
        let deep = asked["recursive"] == true;
        let mut entries = Vec::new();
        for (at, body) in FILES {
            let Some(rest) = at.to_lowercase().strip_prefix(&under).map(str::to_owned) else { continue };
            match rest.split_once('/') {
                None => entries.push(entry(at, body)),
                Some(_) if deep => entries.push(entry(at, body)),
                Some((folder, _)) => {
                    let display = &at[..under.len() + folder.len()];
                    entries.push(json!({ ".tag": "folder", "path_display": display }));
                }
            }
        }
        if entries.is_empty() {
            return not_found();
        }
        axum::Json(json!({ "entries": entries, "has_more": false, "cursor": "c" })).into_response()
    }

    async fn download(headers: HeaderMap) -> Response {
        assert!(authorized(&headers));
        let asked: Value = serde_json::from_str(headers["dropbox-api-arg"].to_str().unwrap()).unwrap();
        let Some((_, body)) = found(asked["path"].as_str().unwrap()) else { return not_found() };
        let Some(range) = headers.get("range") else { return body.into_response() };
        let (start, end) = range.to_str().unwrap().trim_start_matches("bytes=").split_once('-').unwrap();
        let (start, end): (usize, usize) = (start.parse().unwrap(), end.parse().unwrap());
        (StatusCode::PARTIAL_CONTENT, body[start..=end].to_owned()).into_response()
    }

    async fn served() -> (ReadOnly<Dropbox>, Arc<Mock>) {
        let mock = Arc::new(Mock::default());
        let router = Router::new()
            .route("/oauth2/token", post(token))
            .route("/2/files/get_metadata", post(metadata))
            .route("/2/files/list_folder", post(list))
            .route("/2/files/download", post(download))
            .with_state(Arc::clone(&mock));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let auth =
            DropboxAuth::Refresh { app_key: "k".into(), app_secret: Some("s".into()), refresh_token: "rt".into() };
        let endpoints = Endpoints { api: at.clone(), content: at };
        (ReadOnly(Arc::new(Dropbox::with_endpoints(auth, endpoints))), mock)
    }

    #[tokio::test]
    async fn files_are_read_by_their_paths() {
        let (store, mock) = served().await;
        let meta = store.head(&Path::from("finance/a.csv")).await.unwrap();
        assert_eq!((meta.location.as_ref(), meta.size, meta.e_tag.as_deref()), ("finance/a.csv", 8, Some("r1")));
        let whole = store.get(&Path::from("Finance/a.csv")).await.unwrap().bytes().await.unwrap();
        assert_eq!(&whole[..], b"x,y\n1,2\n");
        let options = GetOptions { range: Some(GetRange::Bounded(4..7)), ..Default::default() };
        let part = store.get_opts(&Path::from("Finance/a.csv"), options).await.unwrap();
        assert_eq!(part.range, 4..7);
        assert_eq!(&part.bytes().await.unwrap()[..], b"1,2");
        let missing = store.head(&Path::from("none.csv")).await.unwrap_err();
        assert!(matches!(missing, Error::NotFound { .. }), "{missing}");
        assert_eq!(mock.tokens.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_listing_keeps_the_case_it_was_asked_in() {
        let (store, _) = served().await;
        let all: Vec<_> = store.list(Some(&Path::from("finance"))).try_collect().await.unwrap();
        let names: Vec<_> = all.iter().map(|meta| meta.location.to_string()).collect();
        assert_eq!(names, ["finance/a.csv", "finance/Q1/b.csv"]);
        let shallow = store.list_with_delimiter(Some(&Path::from("Finance"))).await.unwrap();
        let files: Vec<_> = shallow.objects.iter().map(|meta| meta.location.to_string()).collect();
        let folders: Vec<_> = shallow.common_prefixes.iter().map(ToString::to_string).collect();
        assert_eq!((files, folders), (vec!["Finance/a.csv".to_owned()], vec!["Finance/Q1".to_owned()]));
        let none: Vec<_> = store.list(Some(&Path::from("nothing"))).try_collect().await.unwrap();
        assert!(none.is_empty());
    }

    #[test]
    fn a_header_is_ascii() {
        assert_eq!(header_json(&json!({ "path": "/é" })), r#"{"path":"/\u00e9"}"#);
    }
}
