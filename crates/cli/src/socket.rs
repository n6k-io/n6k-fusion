//! One client, from its greeting until it leaves.

use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{CloseFrame, Message, WebSocket};
use futures::stream::{SplitSink, SplitStream};
use futures::{SinkExt, StreamExt};
use n6k_fusion_crossing::QueuedFrame;
use n6k_fusion_crossing::connection::{Connection, hello_err, hello_pending, token_of};
use n6k_fusion_crossing::frame::{HELLO_TIMEOUT_MS, PENDING_INTERVAL_MS};
use n6k_fusion_crossing::served::Served;
use n6k_fusion_host_sql::Planner;
use tokio::runtime::Handle;
use tokio::sync::mpsc::{Receiver, UnboundedReceiver, channel, unbounded_channel};
use tokio::sync::{Mutex, watch};
use tokio::time::{Instant, sleep, timeout};
use tracing::{debug, info};

use crate::auth::{Auth, Refused};
use crate::catalogs::Catalogs;
use crate::mcp;

const GOING_AWAY: u16 = 1001;
const PROTOCOL: u16 = 1002;
const POLICY: u16 = 1008;
const INTERNAL: u16 = 1011;

/// How often a client is asked whether it is there, and how long it may say nothing.
const PING: Duration = Duration::from_secs(20);
const SILENT: Duration = Duration::from_secs(60);
const CLOSES: Duration = Duration::from_secs(2);
/// Text frames that may wait to be answered.
const WAITING: usize = 256;

pub struct Host {
    pub served: Arc<Served>,
    pub catalogs: Arc<Catalogs>,
    pub auth: Auth,
    pub closing: watch::Receiver<bool>,
}

/// Why the server closes the socket.
struct Close(u16, &'static str);

enum Frame {
    Binary(Vec<u8>),
    Text(String),
}

struct Sink(Mutex<SplitSink<WebSocket, Message>>);

impl Sink {
    /// `None` once the client has left.
    async fn send(&self, message: Message) -> Option<()> {
        self.0.lock().await.send(message).await.ok()
    }

    async fn frame(&self, frame: Vec<u8>) -> Option<()> {
        self.send(Message::Binary(frame.into())).await
    }
}

struct Stream {
    stream: SplitStream<WebSocket>,
    heard: watch::Sender<Instant>,
}

impl Stream {
    async fn next(&mut self) -> Option<Frame> {
        loop {
            let message = self.stream.next().await?.ok()?;
            self.heard.send_replace(Instant::now());
            match message {
                Message::Binary(frame) => return Some(Frame::Binary(frame.into())),
                Message::Text(text) => return Some(Frame::Text(text.as_str().to_owned())),
                Message::Close(_) => return None,
                Message::Ping(_) | Message::Pong(_) => {}
            }
        }
    }
}

pub async fn serve(socket: WebSocket, host: Arc<Host>, peer: String) {
    let (sink, stream) = socket.split();
    let (heard, last_heard) = watch::channel(Instant::now());
    let (sink, mut stream) = (Sink(Mutex::new(sink)), Stream { stream, heard });
    let mut closing = host.closing.clone();
    let close = tokio::select! {
        close = converse(&host, &sink, &mut stream, &peer) => close,
        _ = closing.wait_for(|closing| *closing) => Some(Close(GOING_AWAY, "the server is shutting down")),
        () = lost(&sink, &last_heard) => None,
    };
    info!("{peer} disconnected");
    if let Some(Close(code, reason)) = close {
        let frame = CloseFrame { code, reason: reason.into() };
        let _ = timeout(CLOSES, sink.send(Message::Close(Some(frame)))).await;
    }
}

async fn lost(sink: &Sink, heard: &watch::Receiver<Instant>) {
    loop {
        sleep(PING).await;
        if heard.borrow().elapsed() > SILENT {
            return;
        }
        let _ = timeout(PING, sink.send(Message::Ping(Vec::new().into()))).await;
    }
}

/// `None` once the client has left.
async fn converse(host: &Host, sink: &Sink, stream: &mut Stream, peer: &str) -> Option<Close> {
    let Ok(first) = timeout(Duration::from_millis(HELLO_TIMEOUT_MS), stream.next()).await else {
        let why = format!("no FT_HELLO within {HELLO_TIMEOUT_MS}ms");
        sink.frame(hello_err("IOException", &why)).await?;
        return Some(Close(PROTOCOL, "no greeting"));
    };
    let hello = match first? {
        Frame::Binary(frame) => frame,
        Frame::Text(_) => Vec::new(),
    };
    let mut early = None;
    let context = match token_of(&hello) {
        // The connection refuses it.
        None => Default::default(),
        Some(token) => {
            let mut asking = pin!(host.auth.context(&token));
            let known = loop {
                tokio::select! {
                    known = &mut asking => break known,
                    frame = stream.next(), if early.is_none() => early = Some(frame?),
                    () = sleep(Duration::from_millis(PENDING_INTERVAL_MS)) => sink.frame(hello_pending()).await?,
                }
            };
            match known {
                Ok(context) => context,
                Err(Refused::Unauthorized(why)) => {
                    info!("{peer} refused: unauthorized: {why}");
                    sink.frame(hello_err("PermissionException", "unauthorized")).await?;
                    return Some(Close(POLICY, "unauthorized"));
                }
                Err(Refused::Broken) => {
                    sink.frame(hello_err("InvalidInputException", "internal error")).await?;
                    return Some(Close(INTERNAL, "internal error"));
                }
            }
        }
    };
    let (sender, outbound) = unbounded_channel();
    let connection = Connection::new(Arc::clone(&host.served), Arc::clone(&context), Handle::current(), sender);
    let mut connection = connection.with_text_capabilities(vec!["mcp".to_owned()]).with_sql(Arc::new(Planner));
    let (answers, texts) = channel(WAITING);
    let forwarding = forward(sink, outbound, texts);
    let receiving = async {
        let mut answers = Some(answers);
        let mut mcp: Option<mcp::Session> = None;
        let mut frame = Frame::Binary(hello);
        loop {
            match frame {
                Frame::Binary(raw) => {
                    let (replies, broken) = match connection.receive(&raw) {
                        Ok(replies) => (replies, None),
                        Err((replies, error)) => (replies, Some(error)),
                    };
                    for reply in replies {
                        sink.frame(reply).await?;
                    }
                    if let Some(error) = broken {
                        debug!("{peer} broke the protocol: {error}");
                        return Some(Close(PROTOCOL, "protocol error"));
                    }
                    if !connection.granted_text_capabilities().is_empty()
                        && let Some(answers) = answers.take()
                    {
                        let server = mcp::Server::new(host.auth.mode(), &context, host.catalogs.docs());
                        mcp = Some(mcp::Session::start(server, answers, WAITING));
                    }
                }
                Frame::Text(text) => {
                    if let Some(mcp) = &mcp
                        && !mcp.take(text)
                    {
                        return Some(Close(POLICY, "too many messages wait"));
                    }
                }
            }
            frame = match early.take() {
                Some(frame) => frame,
                None => stream.next().await?,
            };
        }
    };
    tokio::select! {
        close = receiving => close,
        () = forwarding => None,
    }
}

/// Ends once the client has left.
async fn forward(sink: &Sink, mut outbound: UnboundedReceiver<QueuedFrame>, mut texts: Receiver<String>) {
    loop {
        let sent = tokio::select! {
            // What is left of it counts it in the client's memory until it is sent.
            Some(mut frame) = outbound.recv() => sink.frame(std::mem::take(&mut frame.bytes)).await,
            Some(text) = texts.recv() => sink.send(Message::Text(text.into())).await,
            else => std::future::pending().await,
        };
        if sent.is_none() {
            return;
        }
    }
}
