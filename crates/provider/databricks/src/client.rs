//! Databricks's Statement Execution API. A result is downloaded from links that hold their own credentials, so no error
//! or log may have one.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::buffer::Buffer;
use arrow::datatypes::SchemaRef;
use arrow::ipc::reader::StreamDecoder;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use n6k_fusion_common::http;
use n6k_fusion_common::memory::{self, Reservation};
use n6k_fusion_common::net::BlockNetworks;
use n6k_fusion_common::probe::{Failed, Failure};
use n6k_fusion_common::types::Columns;
use n6k_fusion_protocol::provider::{Error, ErrorKind};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};
use tokio::runtime::Handle;
use url::Url;

use crate::auth::{Auth, Login};

const STATEMENTS: &str = "/api/2.0/sql/statements";
const WAREHOUSES: &str = "/api/2.0/sql/warehouses";
const ANSWERS: Duration = Duration::from_secs(60);
const DOWNLOADS: Duration = Duration::from_secs(600);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    /// Such as `https://dbc-a1b2c3d4-e5f6.cloud.databricks.com`.
    pub url: String,
    pub warehouse: String,
    pub auth: Auth,
    pub block_networks: BlockNetworks,
}

/// A warehouse, and one login to it for all that share this.
pub struct Workspace {
    http: Client,
    url: Url,
    warehouse: String,
    block: BlockNetworks,
    login: Arc<Login>,
}

#[derive(Debug)]
pub enum Fault {
    /// Databricks's own, of a statement. Its message may hold values of any row, and the statement's text.
    Failed {
        sql_state: String,
        message: String,
    },
    Other(Error),
}

impl From<Error> for Fault {
    fn from(error: Error) -> Self {
        Self::Other(error)
    }
}

impl Fault {
    /// As a client may be told of it.
    pub fn told(self) -> Error {
        let (sql_state, message) = match self {
            Self::Failed { sql_state, message } => (sql_state, message),
            Self::Other(error) => return error,
        };
        log::warn!(target: "n6k_fusion", "databricks failed a statement: {message}");
        // Its SQL is not Databricks's: a syntax error, a function or a use of one that it lacks.
        let is_rejected = ["42601", "42883", "0A000"].contains(&&*sql_state) || sql_state.starts_with("42K");
        if is_rejected {
            return Error::not_implemented("databricks does not run this query");
        }
        let named = message.trim_start().strip_prefix('[').and_then(|rest| rest.split_once(']'));
        let named = named.map_or("an error", |(name, _)| name);
        Error::new(ErrorKind::Upstream, format!("databricks said: {named} (SQLSTATE {sql_state})"))
    }
}

/// `error`, whose URL may be a link.
pub fn unreachable(error: reqwest::Error) -> Error {
    let error = error.without_url();
    let mut said = error.to_string();
    let mut cause = std::error::Error::source(&error);
    while let Some(of) = cause {
        said = format!("{said}: {of}");
        cause = of.source();
    }
    log::warn!(target: "n6k_fusion", "Databricks was not reached: {said}");
    Error::new(ErrorKind::Down, "its Databricks workspace cannot be reached")
}

fn upstream(why: impl std::fmt::Display) -> Error {
    Error::new(ErrorKind::Upstream, format!("databricks: {why}"))
}

impl Workspace {
    pub async fn open(settings: Settings) -> Result<Arc<Self>, String> {
        let Settings { url, warehouse, auth, block_networks: block } = settings;
        let url = Url::parse(&url).map_err(|_| "its host is not one".to_owned())?;
        if !block.is_empty() {
            let host = url.host_str().ok_or("its host is not one")?;
            block.resolve(host, url.port_or_known_default().unwrap_or(443)).await?;
        }
        let http = http::client(&block)?;
        let endpoint = url.join("/oidc/v1/token").map_err(|e| e.to_string())?;
        let login = Arc::new(Login::new(auth, http.clone(), endpoint));
        Ok(Arc::new(Self { http, url, warehouse, block, login }))
    }

    /// Asks for its warehouse, which does not start it.
    pub async fn check(&self) -> Result<(), Failed> {
        let failed = |kind| move |error: Error| (kind, error.message);
        let token = self.login.token().await.map_err(|error| match error.kind {
            ErrorKind::Down => failed(Failure::Unreachable)(error),
            _ => failed(Failure::Auth)(error),
        })?;
        let mut path = self.url.clone();
        path.set_path(WAREHOUSES);
        path.path_segments_mut().expect("it has a host").push(&self.warehouse);
        let asked = self.send(Method::GET, path.path(), None, &token).await;
        let (status, answer) = asked.map_err(failed(Failure::Unreachable))?;
        let kind = match status {
            StatusCode::NOT_FOUND => Failure::NotFound,
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Failure::Auth,
            _ => Failure::Other,
        };
        read(status, answer).map(drop).map_err(failed(kind))
    }

    async fn call(&self, method: Method, path: &str, body: Option<&Value>) -> Result<Value, Error> {
        let token = self.login.token().await?;
        let (status, answer) = self.send(method, path, body, &token).await?;
        read(status, answer)
    }

    async fn send(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        token: &str,
    ) -> Result<(StatusCode, serde_json::Result<Value>), Error> {
        let url = self.url.join(path).map_err(upstream)?;
        http::check(&self.block, &url).map_err(upstream)?;
        let request = self.http.request(method, url).timeout(ANSWERS).header(AUTHORIZATION, format!("Bearer {token}"));
        let request = match body {
            Some(body) => request.header(CONTENT_TYPE, "application/json").body(body.to_string()),
            None => request,
        };
        let response = request.send().await.map_err(unreachable)?;
        let status = response.status();
        Ok((status, serde_json::from_slice(&response.bytes().await.map_err(unreachable)?)))
    }

    /// Runs `sql` in `catalog`, once Databricks has taken it.
    pub async fn run(self: &Arc<Self>, catalog: &str, sql: &str, parameters: Vec<Value>) -> Result<Statement, Fault> {
        let body = json!({
            "warehouse_id": self.warehouse, "catalog": catalog, "statement": sql, "parameters": parameters,
            "format": "ARROW_STREAM", "disposition": "EXTERNAL_LINKS", "wait_timeout": "5s",
        });
        let of = Arc::clone(self);
        // Not dropped with who asks: only its answer tells what to cancel.
        let submitted = tokio::spawn(async move {
            let said = of.call(Method::POST, STATEMENTS, Some(&body)).await?;
            let id = said["statement_id"].as_str().ok_or_else(|| upstream("a statement without an id"))?.to_owned();
            Ok::<_, Error>(Statement { of, id, said })
        });
        let submitted = submitted.await.map_err(|e| Error::new(ErrorKind::Internal, format!("databricks: {e}")))?;
        let mut statement = submitted?;
        statement.wait_while(&["PENDING"]).await?;
        Ok(statement)
    }
}

fn read(status: StatusCode, answer: serde_json::Result<Value>) -> Result<Value, Error> {
    match status {
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
            log::warn!(target: "n6k_fusion", "Databricks answered {status}: {}", message(&answer.unwrap_or_default()));
            Err(upstream(format!("its login may not do this ({status})")))
        }
        _ if status.is_success() => answer.map_err(|e| upstream(format!("an answer that is not JSON: {e}"))),
        _ => Err(upstream(format!("{status} {}", message(&answer.unwrap_or_default())))),
    }
}

fn message(answer: &Value) -> &str {
    answer["message"].as_str().unwrap_or_default()
}

/// Cancelled when it is dropped, unless it has ended.
pub struct Statement {
    of: Arc<Workspace>,
    id: String,
    /// What was last said of it.
    said: Value,
}

impl Statement {
    fn state(&self) -> &str {
        self.said["status"]["state"].as_str().unwrap_or_default()
    }

    async fn wait_while(&mut self, states: &[&str]) -> Result<(), Fault> {
        let mut pause = Duration::from_millis(100);
        while states.contains(&self.state()) {
            tokio::time::sleep(pause).await;
            pause = (pause * 3 / 2).min(Duration::from_secs(2));
            self.said = self.of.call(Method::GET, &format!("{STATEMENTS}/{}", self.id), None).await?;
        }
        match self.state() {
            "PENDING" | "RUNNING" | "SUCCEEDED" => Ok(()),
            "FAILED" => {
                let status = &self.said["status"];
                Err(Fault::Failed {
                    sql_state: status["sql_state"].as_str().unwrap_or_default().to_owned(),
                    message: message(&status["error"]).to_owned(),
                })
            }
            state => Err(upstream(format!("its statement was {}", state.to_lowercase())).into()),
        }
    }

    /// How many chunks its rows are in.
    async fn finished(&mut self) -> Result<u64, Fault> {
        self.wait_while(&["PENDING", "RUNNING"]).await?;
        let manifest = &self.said["manifest"];
        if manifest["truncated"] == true {
            return Err(upstream("it did not give all the rows").into());
        }
        manifest["total_chunk_count"].as_u64().ok_or_else(|| upstream("a result of no known size").into())
    }

    async fn link(&self, at: u64, again: bool) -> Result<(Url, usize), Error> {
        let given = &self.said["result"]["external_links"][0];
        let asked;
        let link = if at == 0 && !again && !given.is_null() {
            given
        } else {
            let path = format!("{STATEMENTS}/{}/result/chunks/{at}", self.id);
            asked = self.of.call(Method::GET, &path, None).await?;
            &asked["external_links"][0]
        };
        let url = link["external_link"].as_str().and_then(|url| Url::parse(url).ok());
        let bytes = link["byte_count"].as_u64().and_then(|bytes| usize::try_from(bytes).ok());
        Ok((url.ok_or_else(|| upstream(format!("chunk {at} has no link")))?, bytes.unwrap_or(0)))
    }

    /// Counted in `held` before it is read.
    async fn chunk(&self, at: u64, held: &mut Reservation) -> Result<Bytes, Error> {
        let mut status = StatusCode::OK;
        // A link may run out before it is read.
        for again in [false, true] {
            let (link, bytes) = self.link(at, again).await?;
            http::check(&self.of.block, &link).map_err(upstream)?;
            held.try_resize(bytes)?;
            let response = self.of.http.get(link).timeout(DOWNLOADS).send().await.map_err(unreachable)?;
            status = response.status();
            if status.is_success() {
                let bytes = response.bytes().await.map_err(unreachable)?;
                held.try_resize(bytes.len())?;
                return Ok(bytes);
            }
        }
        Err(upstream(format!("chunk {at} was not given: {status}")))
    }

    /// Its rows as `schema`. The chunk last read is counted in the memory of the client this is called for.
    pub fn rows(self, schema: SchemaRef) -> BoxStream<'static, Result<RecordBatch, Error>> {
        let reading = Reading {
            statement: self,
            columns: Columns::of_table(&schema),
            chunks: None,
            batches: VecDeque::new(),
            held: memory::reservation(),
        };
        futures::stream::unfold(Some(reading), |reading| async move {
            let mut reading = reading?;
            match reading.next().await {
                Ok(batch) => Some((Ok(batch?), Some(reading))),
                Err(error) => Some((Err(error), None)),
            }
        })
        .boxed()
    }
}

impl Drop for Statement {
    fn drop(&mut self) {
        if !["PENDING", "RUNNING"].contains(&self.state()) {
            return;
        }
        let Ok(runtime) = Handle::try_current() else { return };
        let (of, path) = (Arc::clone(&self.of), format!("{STATEMENTS}/{}/cancel", self.id));
        runtime.spawn(async move {
            if let Err(error) = of.call(Method::POST, &path, Some(&json!({}))).await {
                log::warn!(target: "n6k_fusion", "a Databricks statement was not cancelled: {error}");
            }
        });
    }
}

struct Reading {
    statement: Statement,
    columns: Columns,
    /// The next, and how many there are.
    chunks: Option<(u64, u64)>,
    batches: VecDeque<RecordBatch>,
    held: Reservation,
}

impl Reading {
    async fn next(&mut self) -> Result<Option<RecordBatch>, Error> {
        loop {
            if let Some(batch) = self.batches.pop_front() {
                return Ok(Some(self.columns.fit(&batch)?));
            }
            let (at, count) = match self.chunks {
                Some(chunks) => chunks,
                None => (0, self.statement.finished().await.map_err(Fault::told)?),
            };
            if at == count {
                return Ok(None);
            }
            let bytes = self.statement.chunk(at, &mut self.held).await?;
            self.batches = decoded(bytes).map_err(|e| upstream(format!("chunk {at}: {e}")))?;
            self.chunks = Some((at + 1, count));
        }
    }
}

fn decoded(bytes: Bytes) -> Result<VecDeque<RecordBatch>, arrow::error::ArrowError> {
    let (mut buffer, mut decoder, mut batches) = (Buffer::from(bytes), StreamDecoder::new(), VecDeque::new());
    while !buffer.is_empty() {
        batches.extend(decoder.decode(&mut buffer)?);
    }
    decoder.finish()?;
    Ok(batches)
}
