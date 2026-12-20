use std::collections::HashMap;
use std::ops::Range;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use object_store::path::Path;
use object_store::{Error, ObjectMeta, Result};
use reqwest::header::{CONTENT_LENGTH, ETAG, LAST_MODIFIED, RANGE};
use reqwest::{Client, Response, StatusCode};
use url::Url;

use crate::remote::{Remote, generic};

const NAME: &str = "HTTP";

/// The files of one host each table names, by the whole URL it was given: a query, such as a share link's key, is
/// kept. There is no listing them.
#[derive(Debug)]
pub struct HttpFiles {
    client: Client,
    files: HashMap<Path, Url>,
}

impl HttpFiles {
    pub fn new(files: HashMap<Path, Url>, client: Client) -> Self {
        Self { client, files }
    }

    fn url(&self, location: &Path) -> Result<&Url> {
        self.files.get(location).ok_or_else(|| Error::NotFound {
            path: location.to_string(),
            source: "only the files the tables name are read over HTTP".into(),
        })
    }
}

fn checked(location: &Path, response: Response) -> Result<Response> {
    match response.status() {
        StatusCode::NOT_FOUND => {
            Err(Error::NotFound { path: location.to_string(), source: format!("{}", response.status()).into() })
        }
        status if !status.is_success() => Err(generic(NAME, std::io::Error::other(format!("{location}: {status}")))),
        _ => Ok(response),
    }
}

#[async_trait]
impl Remote for HttpFiles {
    const NAME: &'static str = NAME;

    async fn head(&self, location: &Path) -> Result<ObjectMeta> {
        let response = self.client.head(self.url(location)?.clone()).send().await.map_err(|e| generic(NAME, e))?;
        let response = checked(location, response)?;
        let header = |name| response.headers().get(name).and_then(|value| value.to_str().ok()).map(str::to_owned);
        let last_modified = header(LAST_MODIFIED)
            .and_then(|at| DateTime::parse_from_rfc2822(&at).ok())
            .map_or_else(DateTime::<Utc>::default, |at| at.with_timezone(&Utc));
        let e_tag = header(ETAG);
        let size = match header(CONTENT_LENGTH).and_then(|size| size.parse().ok()) {
            Some(size) => size,
            None => self.fetch(location, None).await?.len() as u64,
        };
        Ok(ObjectMeta { location: location.clone(), last_modified, size, e_tag, version: None })
    }

    async fn fetch(&self, location: &Path, range: Option<Range<u64>>) -> Result<Bytes> {
        let mut request = self.client.get(self.url(location)?.clone());
        if let Some(range) = &range {
            request = request.header(RANGE, format!("bytes={}-{}", range.start, range.end.saturating_sub(1)));
        }
        let response = checked(location, request.send().await.map_err(|e| generic(NAME, e))?)?;
        let partial = response.status() == StatusCode::PARTIAL_CONTENT;
        let bytes = response.bytes().await.map_err(|e| generic(NAME, e))?;
        match range {
            // A server may send the whole file for a range.
            Some(range) if !partial => {
                let end = usize::try_from(range.end).unwrap_or(usize::MAX).min(bytes.len());
                let start = usize::try_from(range.start).unwrap_or(usize::MAX).min(end);
                Ok(bytes.slice(start..end))
            }
            _ => Ok(bytes),
        }
    }

    /// DataFusion lists where a file it looked for is not found: there is none.
    async fn list(&self, _prefix: &Path, _deep: bool) -> Result<(Vec<ObjectMeta>, Vec<Path>)> {
        Ok((Vec::new(), Vec::new()))
    }
}
