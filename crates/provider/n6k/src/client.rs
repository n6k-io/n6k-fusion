//! Sockets to a remote n6k server. One is lent to a transaction, or a read on its own, at a time: a remote limits the
//! memory and links of each.

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::{SinkExt, StreamExt};
use log::debug;
use n6k_fusion_common::net::BlockNetworks;
use n6k_fusion_common::outage::Outage;
use n6k_fusion_protocol::extension::{COMPAT_ESCAPE, COMPAT_SINGLE_ROWS};
use n6k_fusion_protocol::frame::*;
use n6k_fusion_protocol::provider::{Error, ErrorKind};
use rmpv::Value;
use tokio::net::TcpStream;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::{Instant, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::http::Uri;
use tokio_tungstenite::tungstenite::http::uri::InvalidUri;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

/// How long the remote may say nothing while it is greeted, or opens a catalog.
const STALL: Duration = Duration::from_secs(10);
/// How long a socket is quiet before it is asked whether it is there, and before it is taken for lost.
const QUIET: Duration = Duration::from_secs(15);
const SILENT: Duration = Duration::from_secs(45);
/// How long an error waits to be told apart from its catalog being gone.
const DOUBT: Duration = Duration::from_secs(1);
pub const LOG: &str = "n6k_fusion::remote";
const IDLE_SOCKETS: usize = 8;
const MOST_MESSAGE: usize = 256 << 20;

#[derive(Clone, Debug, thiserror::Error)]
pub enum RemoteError {
    /// What the remote said, under its name for the kind of error.
    #[error("{message}")]
    Said { kind: String, message: String },
    /// It is at fault: what it answered makes no sense.
    #[error("{0}")]
    Unexpected(String),
    /// It refused to open a catalog.
    #[error("{0}")]
    NotServed(String),
    #[error("the remote n6k server cannot be reached: {0}")]
    Lost(String),
}

const UNREACHABLE: &str = "its remote n6k server cannot be reached";

impl RemoteError {
    /// To a client, of a catalog that could not be opened.
    fn told(&self) -> String {
        match self {
            Self::Said { .. } => "its remote n6k server refuses this one".to_owned(),
            Self::NotServed(message) => format!("its remote n6k server says: {message}"),
            Self::Unexpected(_) | Self::Lost(_) => UNREACHABLE.to_owned(),
        }
    }

    pub fn said(header: &Header) -> Self {
        Self::Said {
            kind: header.str("exception_type").unwrap_or_default().to_owned(),
            message: header.str("exception_message").unwrap_or("the remote n6k server gave no reason").to_owned(),
        }
    }

    pub fn unexpected(what: impl std::fmt::Display) -> Self {
        Self::Unexpected(format!("the remote n6k server answered with {what}"))
    }
}

impl From<RemoteError> for Error {
    fn from(error: RemoteError) -> Self {
        if let RemoteError::Lost(why) = &error {
            log::warn!(target: LOG, "the connection to a remote n6k server was lost: {why}");
            return Error::new(ErrorKind::Down, UNREACHABLE);
        }
        let kind = match &error {
            // Spelled one way on a link, and another in a reply.
            RemoteError::Said { kind, .. } => match kind.trim_end_matches("Exception") {
                "Constraint" => ErrorKind::Constraint,
                "TransactionContext" | "Transaction" => ErrorKind::Transaction,
                "Permission" => ErrorKind::Permission,
                "Not implemented" | "NotImplemented" => ErrorKind::NotImplemented,
                "IO" => ErrorKind::Unavailable,
                "Invalid Input" | "InvalidInput" => ErrorKind::Invalid,
                "Conversion" => ErrorKind::Conversion,
                "Out of Range" | "OutOfRange" => ErrorKind::OutOfRange,
                "Out of Memory" | "OutOfMemory" => ErrorKind::Exhausted,
                _ => ErrorKind::Other,
            },
            RemoteError::Unexpected(_) | RemoteError::NotServed(_) | RemoteError::Lost(_) => ErrorKind::Other,
        };
        Error::new(kind, error.to_string())
    }
}

/// Frames to and from a remote. It is gone once either end is dropped.
pub struct Wire {
    pub send: UnboundedSender<Vec<u8>>,
    /// An error is the last, and why it is gone.
    pub receive: UnboundedReceiver<Result<Vec<u8>, String>>,
}

#[async_trait]
pub trait Dial: Send + Sync + 'static {
    async fn dial(&self) -> Result<Wire, String>;

    /// In logs.
    fn at(&self) -> String {
        "a remote n6k server".to_owned()
    }
}

pub struct WebSocket(String, BlockNetworks);

impl WebSocket {
    /// `url` as the n6k client takes it: `n6k://host:port/path`, or `n6ks://` for TLS.
    pub fn new(url: &str) -> Result<Self, String> {
        let schemes = [("n6k://", "ws"), ("n6ks://", "wss"), ("ws://", "ws"), ("wss://", "wss")];
        let found = schemes.iter().find_map(|(prefix, scheme)| Some((scheme, url.strip_prefix(prefix)?)));
        let (scheme, rest) = found.ok_or("an n6k url starts with n6k:// or n6ks://")?;
        if rest.contains(['?', '#', '@']) {
            return Err("an n6k url is only a host, a port and a path".to_owned());
        }
        let rest = rest.trim_end_matches('/');
        if rest.is_empty() || rest.starts_with(['/', ':']) {
            return Err("an n6k url names a host".to_owned());
        }
        Ok(Self(format!("{scheme}://{rest}/ws"), BlockNetworks::default()))
    }

    /// Dials the address its host resolves to, once that is outside `block`.
    pub fn blocking(self, block: BlockNetworks) -> Self {
        Self(self.0, block)
    }

    async fn connect(&self, config: WebSocketConfig) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>, String> {
        if self.1.is_empty() {
            let connected = tokio_tungstenite::connect_async_with_config(&self.0, Some(config), true).await;
            return connected.map(|(socket, _)| socket).map_err(|e| e.to_string());
        }
        let uri: Uri = self.0.parse().map_err(|e: InvalidUri| e.to_string())?;
        let host = uri.host().ok_or("an n6k url names a host")?;
        let port = uri.port_u16().unwrap_or(if uri.scheme_str() == Some("wss") { 443 } else { 80 });
        let found = self.1.resolve(host, port).await?;
        let stream = TcpStream::connect(found[0]).await.map_err(|e| e.to_string())?;
        stream.set_nodelay(true).map_err(|e| e.to_string())?;
        let connected = tokio_tungstenite::client_async_tls_with_config(&self.0, stream, Some(config), None).await;
        connected.map(|(socket, _)| socket).map_err(|e| e.to_string())
    }
}

#[async_trait]
impl Dial for WebSocket {
    fn at(&self) -> String {
        self.0.clone()
    }

    async fn dial(&self) -> Result<Wire, String> {
        let config = WebSocketConfig::default().max_message_size(Some(MOST_MESSAGE)).max_frame_size(Some(MOST_MESSAGE));
        let socket = timeout(STALL, self.connect(config)).await.map_err(|_| "it does not answer".to_owned())??;
        let (mut sink, mut stream) = socket.split();
        let (send, mut outbound) = unbounded_channel::<Vec<u8>>();
        let (inbound, receive) = unbounded_channel();
        tokio::spawn(async move {
            while let Some(frame) = outbound.recv().await {
                if sink.send(Message::Binary(frame.into())).await.is_err() {
                    return;
                }
            }
            let _ = sink.close().await;
        });
        tokio::spawn(async move {
            loop {
                let message = tokio::select! {
                    message = stream.next() => message,
                    () = inbound.closed() => return,
                };
                let why = match message {
                    Some(Ok(Message::Close(Some(close)))) => {
                        format!("the remote closed the connection: {} ({})", close.reason, close.code)
                    }
                    Some(Ok(Message::Binary(frame))) => {
                        if inbound.send(Ok(frame.into())).is_err() {
                            return;
                        }
                        continue;
                    }
                    Some(Ok(_)) => continue,
                    Some(Err(error)) => error.to_string(),
                    None => "the connection was closed".to_owned(),
                };
                let _ = inbound.send(Err(why));
                return;
            }
        });
        Ok(Wire { send, receive })
    }
}

pub struct Frame {
    pub header: Header,
    pub body: Vec<u8>,
}

impl Frame {
    fn read(raw: &[u8]) -> Result<Self, RemoteError> {
        let (header, body) = decode(raw).map_err(RemoteError::unexpected)?;
        Ok(Self { header, body: body.to_vec() })
    }
}

/// What a frame answers.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum AnswerTo {
    Open(i64),
    Request(i64, i64),
    Link(i64, i64),
}

#[derive(Default)]
struct SocketState {
    by: HashMap<AnswerTo, UnboundedSender<Frame>>,
    pushes: Option<UnboundedSender<Frame>>,
    opened: HashMap<String, Opened>,
    lost: Option<String>,
}

/// A catalog open on a socket.
#[derive(Clone)]
pub struct Opened {
    pub ns: i64,
    pub capabilities: Vec<String>,
}

pub struct Socket {
    /// In logs.
    id: u64,
    send: UnboundedSender<Vec<u8>>,
    waiting: Arc<Mutex<SocketState>>,
    numbers: AtomicI64,
}

impl Socket {
    async fn connect(dial: &dyn Dial, token: &str, id: u64) -> Result<Self, RemoteError> {
        let Wire { send, mut receive } = dial.dial().await.map_err(RemoteError::Lost)?;
        let hello = vec![
            ("t", FT_HELLO.into()),
            ("token", token.into()),
            ("protocol_version", PROTOCOL_VERSION.into()),
            ("capabilities", strings(&["crossing"])),
        ];
        let _ = send.send(encode(hello, &[]));
        loop {
            let raw =
                timeout(STALL, receive.recv()).await.map_err(|_| RemoteError::Lost("it does not greet".into()))?;
            let raw = raw.ok_or_else(|| RemoteError::Lost("it closed the connection".into()))?;
            let raw = raw.map_err(RemoteError::Lost)?;
            let header = Frame::read(&raw)?.header;
            match header.frame_type() {
                FT_HELLO_PENDING => {}
                FT_HELLO_ACK if header.strings("capabilities").iter().any(|c| c == "crossing") => break,
                FT_HELLO_ACK => return Err(RemoteError::unexpected("no support for links")),
                FT_HELLO_ERR => {
                    let RemoteError::Said { kind, mut message } = RemoteError::said(&header) else { unreachable!() };
                    if !token.is_empty() {
                        message = message.replace(token, "<token>");
                    }
                    return Err(RemoteError::Said { kind, message });
                }
                t => return Err(RemoteError::unexpected(format!("frame {t} before its greeting"))),
            }
        }
        let waiting = Arc::<Mutex<SocketState>>::default();
        tokio::spawn(route(id, receive, send.downgrade(), Arc::clone(&waiting)));
        Ok(Self { id, send, waiting, numbers: AtomicI64::new(0) })
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn is_lost(&self) -> bool {
        self.waiting.lock().expect("waiting lock poisoned").lost.is_some()
    }

    pub fn lost(&self) -> RemoteError {
        let lost = self.waiting.lock().expect("waiting lock poisoned").lost.clone();
        RemoteError::Lost(lost.unwrap_or_else(|| "the connection was lost".to_owned()))
    }

    /// Never used again on this socket.
    pub fn next_number(&self) -> i64 {
        self.numbers.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub fn send(&self, frame: Vec<u8>) -> Result<(), RemoteError> {
        self.send.send(frame).map_err(|_| self.lost())
    }

    /// What answers `of` from now on.
    pub fn subscribe_answers(&self, of: AnswerTo) -> Result<UnboundedReceiver<Frame>, RemoteError> {
        let (sender, receiver) = unbounded_channel();
        let mut waiting = self.waiting.lock().expect("waiting lock poisoned");
        if let Some(lost) = &waiting.lost {
            return Err(RemoteError::Lost(lost.clone()));
        }
        waiting.by.insert(of, sender);
        Ok(receiver)
    }

    pub fn forget(&self, of: AnswerTo) {
        self.waiting.lock().expect("waiting lock poisoned").by.remove(&of);
    }

    pub fn subscribe_pushes(&self) -> UnboundedReceiver<Frame> {
        let (sender, receiver) = unbounded_channel();
        let mut waiting = self.waiting.lock().expect("waiting lock poisoned");
        if waiting.lost.is_none() {
            waiting.pushes = Some(sender);
        }
        receiver
    }

    /// As `open`, whether or not it is open already.
    pub async fn open_afresh(&self, catalog: &str) -> Result<Opened, RemoteError> {
        self.waiting.lock().expect("waiting lock poisoned").opened.remove(catalog);
        self.open(catalog).await
    }

    /// `catalog`, opened on this socket if it is not yet.
    pub async fn open(&self, catalog: &str) -> Result<Opened, RemoteError> {
        if let Some(opened) = self.waiting.lock().expect("waiting lock poisoned").opened.get(catalog) {
            return Ok(opened.clone());
        }
        let opened = self.open_as(self.next_number(), catalog).await?;
        self.waiting.lock().expect("waiting lock poisoned").opened.insert(catalog.to_owned(), opened.clone());
        Ok(opened)
    }

    /// Why the remote no longer opens `catalog`, if it says so.
    async fn refusal(&self, catalog: &str) -> Option<RemoteError> {
        let ns = self.next_number();
        let opened = timeout(DOUBT, self.open_as(ns, catalog)).await;
        if let Ok(Err(refused @ RemoteError::NotServed(_))) = opened {
            self.waiting.lock().expect("waiting lock poisoned").opened.remove(catalog);
            return Some(refused);
        }
        self.forget(AnswerTo::Open(ns));
        let _ = self.send(encode(vec![("t", FT_CANCEL.into()), ("ns", ns.into()), ("id", 0.into())], &[]));
        None
    }

    async fn open_as(&self, ns: i64, catalog: &str) -> Result<Opened, RemoteError> {
        debug!(target: LOG, "socket {}: opening {catalog:?} as ns {ns}", self.id);
        let mut answers = self.subscribe_answers(AnswerTo::Open(ns))?;
        self.send(encode(
            vec![
                ("t", FT_OPEN.into()),
                ("ns", ns.into()),
                ("catalog", catalog.into()),
                (
                    "capabilities",
                    strings(&["has_function", "rpc_signatures", CAP_SUPPORTS, COMPAT_ESCAPE, COMPAT_SINGLE_ROWS]),
                ),
            ],
            &[],
        ))?;
        let opened = loop {
            let answer = timeout(STALL, answers.recv()).await;
            let answer = answer.map_err(|_| RemoteError::Lost(format!("it does not open {catalog:?}")))?;
            let header = answer.ok_or_else(|| self.lost())?.header;
            match header.frame_type() {
                FT_OPEN_PENDING => {}
                FT_OPEN_ACK => break Ok(Opened { ns, capabilities: header.strings("capabilities") }),
                _ => break Err(RemoteError::NotServed(RemoteError::said(&header).to_string())),
            }
        };
        self.forget(AnswerTo::Open(ns));
        debug!(target: LOG, "socket {}: ns {ns}: {}", self.id, outcome(&opened));
        opened
    }

    /// Everything the remote answers a request with, up to its end: each header, and the Arrow parts as one.
    pub async fn request(&self, ns: i64, op: i64, fields: Vec<(&str, Value)>) -> Result<(Vec<Header>, Vec<u8>), Error> {
        let mut reply = Reply::to(self, ns, op, fields)?;
        let (socket, id, began) = (self.id, reply.id, Instant::now());
        debug!(target: LOG, "socket {socket}: request {id}: op {op} of ns {ns}");
        let (mut headers, mut arrow) = (Vec::new(), Vec::new());
        loop {
            let next = reply.next().await;
            if let Err(error) = &next {
                debug!(target: LOG, "socket {socket}: request {id}: failed after {:?}: {error}", began.elapsed());
            }
            let Some(Frame { header, body }) = next? else { break };
            arrow.extend_from_slice(&body);
            headers.push(header);
        }
        debug!(target: LOG, "socket {socket}: request {id}: answered after {:?}", began.elapsed());
        Ok((headers, arrow))
    }
}

/// What a remote answers a request with. The request is cancelled if this is let go of before its end.
pub struct Reply<S: Deref<Target = Socket>> {
    socket: S,
    ns: i64,
    id: i64,
    answers: UnboundedReceiver<Frame>,
    /// The frame last given has a credit to give back, once another is wanted.
    owes: bool,
    over: bool,
}

impl<S: Deref<Target = Socket>> Reply<S> {
    fn to(socket: S, ns: i64, op: i64, fields: Vec<(&str, Value)>) -> Result<Self, RemoteError> {
        let id = socket.next_number();
        let answers = socket.subscribe_answers(AnswerTo::Request(ns, id))?;
        let reply = Self { socket, ns, id, answers, owes: false, over: false };
        let mut header = vec![("t", FT_REQ.into()), ("ns", ns.into()), ("id", id.into()), ("op", op.into())];
        header.extend(fields);
        reply.socket.send(encode(header, &[]))?;
        Ok(reply)
    }

    /// `None` after its end, which is given too.
    pub async fn next(&mut self) -> Result<Option<Frame>, Error> {
        if self.over {
            return Ok(None);
        }
        if std::mem::take(&mut self.owes) {
            let credit = vec![("t", FT_CREDIT.into()), ("ns", self.ns.into()), ("id", self.id.into()), ("n", 1.into())];
            self.socket.send(encode(credit, &[]))?;
        }
        let frame = self.answers.recv().await.ok_or_else(|| self.socket.lost())?;
        match frame.header.frame_type() {
            FT_ERR => {
                self.over = true;
                return Err(RemoteError::said(&frame.header).into());
            }
            FT_RESP_END => self.over = true,
            FT_RESP_CHUNK => self.owes = frame.header.bool("arrow") == Some(true),
            _ => {}
        }
        Ok(Some(frame))
    }
}

impl Reply<Lent> {
    pub fn lent(&self) -> &Lent {
        &self.socket
    }
}

impl<S: Deref<Target = Socket>> Drop for Reply<S> {
    fn drop(&mut self) {
        self.socket.forget(AnswerTo::Request(self.ns, self.id));
        if !self.over {
            let cancel = vec![("t", FT_CANCEL.into()), ("ns", self.ns.into()), ("id", self.id.into())];
            let _ = self.socket.send(encode(cancel, &[]));
        }
    }
}

pub fn outcome<T>(result: &Result<T, RemoteError>) -> String {
    result.as_ref().map_or_else(|error| format!("failed: {error}"), |_| "done".to_owned())
}

/// Gives each frame to what waits for it, until the socket is lost or let go of.
async fn route(
    id: u64,
    mut receive: UnboundedReceiver<Result<Vec<u8>, String>>,
    send: tokio::sync::mpsc::WeakUnboundedSender<Vec<u8>>,
    waiting: Arc<Mutex<SocketState>>,
) {
    let mut heard = Instant::now();
    let mut quiet = tokio::time::interval(QUIET);
    let reply = |t: i64, id: Option<i64>| {
        let mut header = vec![("t", t.into())];
        header.extend(id.map(|id| ("id", id.into())));
        send.upgrade().is_some_and(|send| send.send(encode(header, &[])).is_ok())
    };
    let lost = loop {
        let raw = tokio::select! {
            raw = receive.recv() => match raw {
                Some(Ok(raw)) => raw,
                Some(Err(why)) => break why,
                None => break "the connection was closed".to_owned(),
            },
            _ = quiet.tick() => {
                if heard.elapsed() > SILENT {
                    break format!("it has said nothing for {} seconds", SILENT.as_secs());
                }
                if heard.elapsed() >= QUIET && !reply(FT_PING, None) {
                    break "the connection was closed".to_owned();
                }
                continue;
            }
        };
        heard = Instant::now();
        let frame = match Frame::read(&raw) {
            Ok(frame) => frame,
            Err(error) => break error.to_string(),
        };
        let header = &frame.header;
        let (ns, int) = (header.int("ns").unwrap_or(0), |key| header.int(key).unwrap_or(0));
        let of = match header.frame_type() {
            FT_PING => {
                reply(FT_PONG, header.int("id"));
                continue;
            }
            FT_OPEN_ACK | FT_OPEN_ERR | FT_OPEN_PENDING => AnswerTo::Open(ns),
            FT_RESP_SCHEMA | FT_RESP_CHUNK | FT_RESP_END | FT_ERR => AnswerTo::Request(ns, int("id")),
            FT_LINK_END | FT_STREAM_DATA | FT_STREAM_END | FT_STREAM_CREDIT => AnswerTo::Link(ns, int("link")),
            FT_PUSH => {
                let mut waiting = waiting.lock().expect("waiting lock poisoned");
                if header.int("op") == Some(OP_CATALOGS_CHANGED) {
                    // One that is served again later is opened anew.
                    let listed = header.strings("catalogs");
                    waiting.opened.retain(|catalog, _| listed.contains(catalog));
                }
                if let Some(pushes) = &waiting.pushes {
                    let _ = pushes.send(frame);
                }
                continue;
            }
            _ => continue,
        };
        // One it does not know is of something already let go of.
        if let Some(to) = waiting.lock().expect("waiting lock poisoned").by.get(&of) {
            let _ = to.send(frame);
        }
    };
    debug!(target: LOG, "socket {id}: over: {lost}");
    let mut waiting = waiting.lock().expect("waiting lock poisoned");
    *waiting = SocketState { lost: Some(lost), ..SocketState::default() };
}

/// A remote n6k server, and the sockets to it.
pub struct Remote {
    /// In logs.
    id: u64,
    dial: Box<dyn Dial>,
    token: String,
    /// `None` once it is closed.
    idle: Mutex<Option<Vec<Socket>>>,
    /// By catalog.
    outages: Mutex<HashMap<String, Arc<Outage>>>,
}

impl Remote {
    pub fn new(dial: impl Dial, token: &str) -> Arc<Self> {
        static IDS: AtomicU64 = AtomicU64::new(1);
        let id = IDS.fetch_add(1, Ordering::Relaxed);
        Arc::new(Self {
            id,
            dial: Box::new(dial),
            token: token.to_owned(),
            idle: Mutex::new(Some(Vec::new())),
            outages: Mutex::default(),
        })
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    /// Those that are lent close once they are given back. No other is made.
    pub fn close(&self) {
        let idle = self.idle.lock().expect("idle lock poisoned").take();
        debug!(target: LOG, "remote {}: closed, with {} idle sockets", self.id, idle.map_or(0, |idle| idle.len()));
    }

    /// Whether `catalog` can be opened.
    pub fn outage(&self, catalog: &str) -> Arc<Outage> {
        let mut outages = self.outages.lock().expect("outages lock poisoned");
        let new = || Arc::new(Outage::new(format!("{catalog} of {}", self.dial.at())));
        Arc::clone(outages.entry(catalog.to_owned()).or_insert_with(new))
    }

    /// Notes whether `catalog` could be opened.
    pub fn note<T>(&self, catalog: &str, opened: &Result<T, RemoteError>) {
        match opened {
            Ok(_) => self.outage(catalog).end(),
            Err(error) => drop(self.outage(catalog).begin(error.told(), error.to_string())),
        }
    }

    /// As `lend`, with an error for clients.
    pub async fn lend_to_client(self: &Arc<Self>, catalog: &str) -> Result<(Lent, Opened), Error> {
        let lent = self.lend(catalog).await;
        lent.map_err(|error| self.outage(catalog).begin(error.told(), error.to_string()))
    }

    /// A socket of its own, which is not shared.
    pub async fn connect(&self) -> Result<Socket, RemoteError> {
        if self.idle.lock().expect("idle lock poisoned").is_none() {
            return Err(RemoteError::Lost("it is closed".to_owned()));
        }
        static IDS: AtomicU64 = AtomicU64::new(1);
        let (id, began) = (IDS.fetch_add(1, Ordering::Relaxed), Instant::now());
        debug!(target: LOG, "remote {}: socket {id}: connecting", self.id);
        let socket = Socket::connect(&*self.dial, &self.token, id).await;
        debug!(target: LOG, "remote {}: socket {id}: connect {} after {:?}", self.id, outcome(&socket), began.elapsed());
        socket
    }

    fn take_idle(&self) -> Option<Socket> {
        let mut idle = self.idle.lock().expect("idle lock poisoned");
        let idle = idle.as_mut()?;
        idle.retain(|socket| !socket.is_lost());
        idle.pop()
    }

    /// A socket with `catalog` open, until what is lent is dropped.
    pub async fn lend(self: &Arc<Self>, catalog: &str) -> Result<(Lent, Opened), RemoteError> {
        let lent = self.find_or_connect(catalog).await;
        self.note(catalog, &lent);
        lent
    }

    async fn find_or_connect(self: &Arc<Self>, catalog: &str) -> Result<(Lent, Opened), RemoteError> {
        while let Some(socket) = self.take_idle() {
            let mut lent = Lent { socket: Some(socket), remote: Arc::clone(self) };
            match lent.open(catalog).await {
                Err(RemoteError::Lost(_)) => drop(lent.socket.take()),
                opened => return opened.map(|opened| (lent, opened)),
            }
        }
        let lent = Lent { socket: Some(self.connect().await?), remote: Arc::clone(self) };
        let opened = lent.open(catalog).await?;
        Ok((lent, opened))
    }
}

pub struct Lent {
    socket: Option<Socket>,
    remote: Arc<Remote>,
}

impl Lent {
    /// Lent until the answer is let go of.
    pub fn ask(self, ns: i64, op: i64, fields: Vec<(&str, Value)>) -> Result<Reply<Self>, RemoteError> {
        Reply::to(self, ns, op, fields)
    }

    /// `error`, which is all that was answered, or that `catalog` is unavailable. It may have gone since it was opened,
    /// before this socket heard of it, and an error of that is like others.
    pub async fn explain(&self, catalog: &str, error: Error) -> Error {
        if !matches!(error.kind, ErrorKind::Invalid | ErrorKind::Unavailable) {
            return error;
        }
        match self.refusal(catalog).await {
            Some(refused) => self.remote.outage(catalog).begin(refused.told(), refused.to_string()),
            None => error,
        }
    }
}

impl Deref for Lent {
    type Target = Socket;

    fn deref(&self) -> &Socket {
        self.socket.as_ref().expect("held until it is dropped")
    }
}

impl Drop for Lent {
    fn drop(&mut self) {
        let mut idle = self.remote.idle.lock().expect("idle lock poisoned");
        let socket = self.socket.take().filter(|socket| !socket.is_lost());
        if let Some(idle) = idle.as_mut().filter(|idle| idle.len() < IDLE_SOCKETS) {
            idle.extend(socket);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls() {
        for (url, expected) in [
            ("n6k://host", "ws://host/ws"),
            ("n6ks://host:8443/some/path/", "wss://host:8443/some/path/ws"),
            ("ws://host", "ws://host/ws"),
        ] {
            assert_eq!(WebSocket::new(url).unwrap().0, expected);
        }
        for bad in ["host", "http://host", "n6k://", "n6k://:80", "n6k:///path", "n6k://host?x=1", "n6k://me:pw@host"] {
            assert!(WebSocket::new(bad).is_err(), "{bad}");
        }
    }

    #[tokio::test]
    async fn blocked_networks_are_not_dialled() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("n6k://localhost:{}", listener.local_addr().unwrap().port());
        let dialled = WebSocket::new(&url).unwrap().blocking(BlockNetworks::sandbox()).dial().await;
        let error = dialled.err().unwrap();
        assert!(error.contains("blocked network"), "{error}");
    }
}
