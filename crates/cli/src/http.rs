use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{ConnectInfo, State};
use axum::http::header::{ACCESS_CONTROL_ALLOW_ORIGIN, ORIGIN, VARY};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{Value, json};
use tracing::info;

use crate::socket::{self, Host};

/// A client sends its rows in pieces, and may send this much before it is known.
const MOST_MESSAGE: usize = 16 << 20;

pub struct Web {
    pub host: Arc<Host>,
    /// Any, if there are none.
    pub origins: Vec<String>,
    /// 0 for no limit.
    pub max_connections: usize,
    pub connected: Arc<AtomicUsize>,
    /// RFC 9728's, for those that sign in by OIDC.
    pub resource: Option<Value>,
    /// Where `--pg-addr` listens.
    pub pg_port: Option<u16>,
}

pub fn router(web: Arc<Web>) -> Router {
    Router::new()
        .route("/ws", get(ws))
        .route("/healthz", get(|| async { "ok\n" }))
        .route("/.well-known/n6k-auth", get(auth))
        .route("/.well-known/oauth-protected-resource", get(resource))
        .with_state(web)
}

impl Web {
    /// A browser names its page's origin; whatever names none is not one.
    fn allows(&self, headers: &HeaderMap) -> bool {
        let Some(origin) = headers.get(ORIGIN) else {
            return true;
        };
        self.origins.is_empty() || self.origins.iter().any(|allowed| allowed == "*" || allowed.as_bytes() == origin)
    }

    fn public(&self, headers: &HeaderMap, body: Value) -> Response {
        let mut response = Json(body).into_response();
        if let Some(origin) = headers.get(ORIGIN).filter(|_| self.allows(headers)) {
            response.headers_mut().insert(ACCESS_CONTROL_ALLOW_ORIGIN, origin.clone());
        }
        response.headers_mut().insert(VARY, HeaderValue::from_static("Origin"));
        response
    }
}

async fn auth(State(web): State<Arc<Web>>, headers: HeaderMap) -> Response {
    let mut told = json!({ "mode": web.host.auth.mode() });
    if let Some(port) = web.pg_port {
        told["pg_port"] = port.into();
    }
    web.public(&headers, told)
}

async fn resource(State(web): State<Arc<Web>>, headers: HeaderMap) -> Response {
    match &web.resource {
        Some(resource) => web.public(&headers, resource.clone()),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

/// Counts a client until it leaves.
pub struct Connected(pub Arc<AtomicUsize>);

impl Drop for Connected {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

async fn ws(
    State(web): State<Arc<Web>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    if !web.allows(&headers) {
        info!("{peer} refused: its origin is not allowed");
        return (StatusCode::FORBIDDEN, "origin not allowed\n").into_response();
    }
    let others = web.connected.fetch_add(1, Ordering::SeqCst);
    let connected = Connected(Arc::clone(&web.connected));
    if web.max_connections > 0 && others >= web.max_connections {
        info!("{peer} refused: {others} are connected");
        return (StatusCode::SERVICE_UNAVAILABLE, "too many connections\n").into_response();
    }
    info!("{peer} connected");
    let host = Arc::clone(&web.host);
    upgrade.max_message_size(MOST_MESSAGE).max_frame_size(MOST_MESSAGE).on_upgrade(move |socket| async move {
        let _connected = connected;
        socket::serve(socket, host, peer.to_string()).await;
    })
}
