use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use rmpv::Value;
use tokio::runtime::Handle;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout_at};

use crate::error::LinkError;
use crate::event::{self, Ending, Facts, Kind, Outcome};
use crate::frame::*;
use crate::idle::{ClientTransaction, OpenLink, Partial, Watched};
use crate::rpc::{Call, bind_arguments};
use crate::served::{Attached, Entry, Served, State};
use crate::statement::{Logged, Statement, commit};
use crate::stream::{
    CONTROL_STREAM, CROSSING_COMMIT, CROSSING_DONE, CROSSING_ROLLBACK, Incoming, LinkOut, Outbound, Sent, Uncredited,
    control_error, into_far, link_end, parse_plan_frame, slice_stream, stream_data_frames, stream_end, stream_payload,
};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use n6k_fusion_core::context::Scope;
use n6k_fusion_core::context::{self, Context};
use n6k_fusion_core::database::{Database, Rpc};
use n6k_fusion_core::memory::ClientMemory;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

/// The most one frame of a plan may hold, however many pieces it comes in. One of rows may hold half of what its
/// client may use.
const MAX_CONTROL_BYTES: usize = 16 << 20;
/// What a frame in pieces takes besides them.
const PARTIAL_BYTES: usize = 256;
/// Links a socket may have and not close, those that have ended or were refused included.
const MAX_KNOWN_LINKS: usize = 4096;
/// Databases that are not open yet, which a socket may wait for at once.
const MAX_OPENING: usize = 64;

const SERVER_HELLO_CAPS: &[&str] = &["crossing"];
const SERVER_OPEN_CAPS: &[&str] = &["catalog_plans", "has_function", "rpc_signatures"];

#[derive(Debug, thiserror::Error)]
pub enum ProtocolError {
    #[error(transparent)]
    Frame(#[from] FrameError),
    #[error("handshake rejected")]
    HandshakeRejected,
    #[error("frame type {0} is not one a client sends")]
    UnexpectedFrame(i64),
    #[error("frame for link {link} on ns {ns}, which was never opened")]
    UnknownLink { ns: i64, link: i64 },
    #[error("link {link} on ns {ns} is already open")]
    DuplicateLink { ns: i64, link: i64 },
    #[error("more than {DEFAULT_BATCH_CREDITS} frames without credit on stream {stream} of link {link}")]
    NoCredit { link: i64, stream: i64 },
    #[error("more than {MAX_KNOWN_LINKS} links that were not closed")]
    TooManyLinks,
    #[error("the client does not read what it is sent")]
    NotReading,
    #[error("link frame on ns {0}, which is not open")]
    UnknownSession(i64),
}

/// On `Err`, send the frames and then close the socket.
pub type Reply = Result<Vec<Vec<u8>>, (Vec<Vec<u8>>, ProtocolError)>;

#[derive(Default)]
enum Phase {
    /// Waiting for the next control frame.
    #[default]
    Open,
    /// A statement or commit runs; it may send the link's `LINK_END` (`link_ended`).
    Running(JoinHandle<()>),
    /// `LINK_END` has been sent.
    Ended,
}

struct LinkState {
    outbound: LinkOut,
    partial: Partial,
    credits: HashMap<i64, Arc<Semaphore>>,
    phase: Phase,
    /// The running statement's near → far rows.
    incoming: Option<UnboundedSender<Incoming>>,
    uncredited: Uncredited,
    transaction: Arc<ClientTransaction>,
    /// A statement has run on the link.
    used: bool,
    link_ended: Arc<AtomicBool>,
    /// The running statement has said `DONE`.
    done: Arc<AtomicBool>,
}

impl LinkState {
    fn new(outbound: &Outbound, transaction: Arc<ClientTransaction>) -> Self {
        Self {
            outbound: LinkOut::new(outbound.clone()),
            partial: Arc::default(),
            credits: HashMap::new(),
            phase: Phase::Open,
            incoming: None,
            uncredited: Arc::default(),
            transaction,
            used: false,
            link_ended: Arc::default(),
            done: Arc::default(),
        }
    }

    /// The client is done with the link: if its transaction was not, that rolls back.
    fn close(&self) {
        if let Phase::Running(task) = &self.phase {
            task.abort();
        }
        if !matches!(self.phase, Phase::Ended) && !self.link_ended.load(Ordering::SeqCst) {
            self.transaction.log.end(Ending::rolled_back(Outcome::Cancelled, None));
            self.transaction.transactions.roll_back();
        }
    }

    /// A finished task leaves the link open for its next statement, unless it ended the link. One that has said
    /// `DONE` may not have finished yet.
    fn settle(&mut self) {
        if self.transaction.is_over() {
            self.incoming = None;
            self.phase = Phase::Ended;
            return;
        }
        if let Phase::Running(task) = &self.phase
            && (task.is_finished() || self.done.load(Ordering::SeqCst))
        {
            self.incoming = None;
            self.phase = if self.link_ended.load(Ordering::SeqCst) { Phase::Ended } else { Phase::Open };
        }
    }
}

/// Synchronous replies come back from `receive`; everything else goes to `outbound`, from several tasks.
pub struct Connection {
    served: Arc<Served>,
    /// What `served` tells the client of changes to.
    attached: Attached,
    /// From the host that accepted the socket: who the client is.
    context: Context,
    /// What the host keeps for it.
    kept: Option<Arc<dyn Any + Send + Sync>>,
    memory: Arc<ClientMemory>,
    runtime: Handle,
    outbound: Outbound,
    greeted: bool,
    /// What the host answers text frames as, of `mcp` and `jsonrpc`; once greeted, those the client offered.
    text: Vec<String>,
    sessions: BTreeMap<i64, Session>,
    /// By the `ns` that waits for it.
    opening: BTreeMap<i64, Opening>,
    links: HashMap<(i64, i64), LinkState>,
    /// By the `txn` its links were opened with.
    transactions: HashMap<String, Weak<ClientTransaction>>,
    watched: Watched,
    requests: HashMap<(i64, i64), InFlight>,
    log: event::Entry,
}

struct InFlight {
    credits: Arc<Semaphore>,
    task: JoinHandle<()>,
}

/// An `OPEN`ed `ns`: the database its catalog name named.
struct Session {
    name: String,
    /// As served when `database` was bound from it.
    source: Arc<Entry>,
    /// For this connection's context.
    database: Arc<dyn Database>,
    /// Why it is not there any more.
    gone: Option<String>,
}

/// An `OPEN` that waits for its database.
struct Opening {
    task: JoinHandle<()>,
    answer: Arc<Mutex<Answer>>,
}

enum Answer {
    Waiting,
    /// An `OPEN_ACK` or `OPEN_ERR` has been sent.
    Sent(Option<Session>),
    /// The client waits no longer.
    Unwanted,
}

/// An `OPEN`, and what answers it.
struct Asked {
    ns: i64,
    catalog: String,
    capabilities: Vec<String>,
    served: Arc<Served>,
    context: Context,
    attached: Attached,
    outbound: Outbound,
}

impl Asked {
    /// `None` while it is opening.
    fn settled(&self) -> Option<Result<Session, String>> {
        let name = &self.catalog;
        let Some(source) = self.served.get(name, &self.context) else {
            return Some(Err(not_served(name)));
        };
        let database = match &source.state {
            State::Opening => return None,
            State::Failed(why) => return Some(Err(why.clone())),
            State::Open(database) => bound(database, &self.context),
        };
        Some(match database {
            Ok(database) => Ok(Session { name: name.clone(), source, database, gone: None }),
            Err(e) => Err(format!("{name}: {e}")),
        })
    }

    /// The session, if there is one, and the frame that says so or why not.
    fn answer(&self, settled: Result<Session, String>) -> (Option<Session>, Vec<u8>) {
        let session = match settled {
            Ok(session) => session,
            Err(why) => return (None, open_err(self.ns, &why)),
        };
        let ack = vec![
            ("t", FT_OPEN_ACK.into()),
            ("ns", self.ns.into()),
            ("max_concurrent_reqs", MAX_CONCURRENT_REQS.into()),
            ("default_batch_credits", DEFAULT_BATCH_CREDITS.into()),
            ("capabilities", strings(&self.capabilities)),
        ];
        (Some(session), encode(ack, &[]))
    }

    async fn wait(self, answer: Arc<Mutex<Answer>>) {
        let mut changes = self.served.settled();
        let interval = Duration::from_millis(PENDING_INTERVAL_MS);
        let mut next = Instant::now() + interval;
        loop {
            if let Some(settled) = self.settled() {
                let mut answer = answer.lock().expect("answer lock poisoned");
                if matches!(*answer, Answer::Unwanted) {
                    return;
                }
                let (session, frame) = self.answer(settled);
                // Held until the frame is sent: no notice of the database may come before it.
                let mut attached = self.attached.lock().expect("attached lock poisoned");
                if session.is_some() {
                    attached.insert(self.ns, self.catalog.clone());
                }
                *answer = Answer::Sent(session);
                let _ = self.outbound.send(frame);
                return;
            }
            if timeout_at(next, changes.changed()).await.is_err() {
                let _ = self.outbound.send(open_pending(self.ns, &self.catalog));
                next += interval;
            }
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.log.end(Outcome::Ok, None);
        for state in self.links.values() {
            if let Phase::Running(task) = &state.phase {
                task.abort();
            }
        }
        for request in self.requests.values() {
            request.task.abort();
        }
        for opening in self.opening.values() {
            opening.task.abort();
        }
    }
}

/// Never past what a stream starts with, whatever the client says it took.
fn top_up(credits: &Semaphore, n: i64) {
    let room = (DEFAULT_BATCH_CREDITS as usize).saturating_sub(credits.available_permits());
    credits.add_permits(room.min(n.max(0) as usize));
}

fn intersect(offered: &[String], ours: &[&str]) -> Vec<String> {
    ours.iter().filter(|c| offered.iter().any(|o| o == *c)).map(|c| (*c).to_owned()).collect()
}

fn check_hello(header: &Header) -> Result<(), String> {
    if header.frame_type() != FT_HELLO {
        return Err("first frame must be FT_HELLO".to_owned());
    }
    match header.int("protocol_version") {
        Some(PROTOCOL_VERSION) => Ok(()),
        Some(v) => Err(format!("protocol_version {v} is not {PROTOCOL_VERSION}")),
        None => Err("FT_HELLO has no protocol_version".to_owned()),
    }
}

/// What a client's first frame says it is; `None` if a `Connection` will refuse that frame.
pub fn token_of(first: &[u8]) -> Option<String> {
    let (header, _) = decode(first).ok()?;
    check_hello(&header).ok()?;
    Some(header.str("token").unwrap_or_default().to_owned())
}

pub fn hello_pending() -> Vec<u8> {
    encode(vec![("t", FT_HELLO_PENDING.into())], &[])
}

pub fn hello_err(exception_type: &str, message: &str) -> Vec<u8> {
    encode(
        vec![
            ("t", FT_HELLO_ERR.into()),
            ("exception_type", exception_type.into()),
            ("exception_message", message.into()),
        ],
        &[],
    )
}

fn open_pending(ns: i64, catalog: &str) -> Vec<u8> {
    let message = format!("{catalog} is not open yet");
    encode(vec![("t", FT_OPEN_PENDING.into()), ("ns", ns.into()), ("message", message.into())], &[])
}

fn open_err(ns: i64, message: &str) -> Vec<u8> {
    encode(
        vec![
            ("t", FT_OPEN_ERR.into()),
            ("ns", ns.into()),
            ("exception_type", "IOException".into()),
            ("exception_message", message.into()),
        ],
        &[],
    )
}

fn bound(source: &Arc<dyn Database>, context: &Context) -> Result<Arc<dyn Database>, String> {
    Ok(source.bind(context)?.unwrap_or_else(|| Arc::clone(source)))
}

fn err(id: i64, ns: i64, exception_type: &str, message: &str) -> Vec<u8> {
    encode(
        vec![
            ("t", FT_ERR.into()),
            ("id", id.into()),
            ("ns", ns.into()),
            ("exception_type", exception_type.into()),
            ("exception_message", message.into()),
        ],
        &[],
    )
}

/// A stream frame is `[u32 little-endian header length][header][Arrow IPC]`; control frames have no Arrow.
fn control_header(payload: &[u8]) -> Result<&str, LinkError> {
    let bad = || LinkError::invalid_input("malformed control frame");
    let length = u32::from_le_bytes(payload.get(..4).ok_or_else(bad)?.try_into().map_err(|_| bad())?) as usize;
    std::str::from_utf8(payload.get(4..4 + length).ok_or_else(bad)?).map_err(|_| bad())
}

/// A `duckdb_functions()` row (`TABLES_LIST` `functions`).
fn function_row(schema: &str, name: &str, rpc: &Rpc) -> Value {
    map(vec![
        ("schema", schema.into()),
        ("name", name.into()),
        ("type", "table".into()),
        ("description", Value::Nil),
        ("comment", Value::Nil),
        ("parameters", strings(&rpc.params.iter().map(|p| p.name.as_str()).collect::<Vec<_>>())),
        ("parameter_types", strings(&rpc.params.iter().map(|p| p.type_name.as_str()).collect::<Vec<_>>())),
        ("return_type", Value::Nil),
        ("examples", Value::Array(Vec::new())),
    ])
}

/// A `TABLES_LIST` `table_functions` row: one overload, every parameter positional-or-named.
fn table_function_row(schema: &str, name: &str, rpc: &Rpc) -> Value {
    let params = rpc
        .params
        .iter()
        .map(|p| {
            map(vec![
                ("name", p.name.as_str().into()),
                ("kind", "standard".into()),
                ("type", p.type_name.as_str().into()),
                ("default", p.default.as_deref().map_or(Value::Nil, Value::from)),
            ])
        })
        .collect();
    map(vec![
        ("schema", schema.into()),
        ("name", name.into()),
        ("type", "table".into()),
        ("comment", Value::Nil),
        ("description", Value::Nil),
        ("examples", Value::Array(Vec::new())),
        (
            "overloads",
            Value::Array(vec![map(vec![("params", Value::Array(params)), ("options", Value::Array(Vec::new()))])]),
        ),
    ])
}

fn not_served(name: &str) -> String {
    format!("this server has no database named {name}")
}

fn verb_of(op: i64) -> Option<&'static str> {
    Some(match op {
        OP_CATALOG_LIST => "list databases",
        OP_SCHEMA_LIST => "list schemas",
        OP_TABLES_LIST => "list tables",
        OP_TABLE_SCHEMA => "describe",
        OP_HAS_FUNCTION => "has function",
        OP_RPC_SCALAR => "call",
        _ => return None,
    })
}

/// The table or RPC a request names.
fn asked_of(header: &Header, catalog: Option<&str>) -> Vec<String> {
    let named = match header.int("op") {
        Some(OP_TABLE_SCHEMA) => header.str("table"),
        Some(OP_RPC_SCALAR) => header.str("function"),
        _ => None,
    };
    let schema = header.str("schema").unwrap_or("main");
    named.map(|name| format!("{}.{schema}.{name}", catalog.unwrap_or_default())).into_iter().collect()
}

fn resp_end(id: i64, ns: i64) -> Vec<u8> {
    encode(vec![("t", FT_RESP_END.into()), ("id", id.into()), ("ns", ns.into())], &[])
}

impl Connection {
    pub fn new(served: Arc<Served>, context: Context, runtime: Handle, outbound: UnboundedSender<Sent>) -> Self {
        let attached = Attached::default();
        let memory = Arc::new(ClientMemory::new(Arc::clone(&served.memory)));
        let outbound = Outbound::new(outbound, Arc::clone(&memory) as _);
        let log = served.events.start(Kind::Connection, &context);
        let watched = Watched::new(served.idle_timeout, &runtime);
        Self {
            served,
            attached,
            context,
            kept: None,
            memory,
            runtime,
            outbound,
            greeted: false,
            text: Vec::new(),
            sessions: BTreeMap::new(),
            opening: BTreeMap::new(),
            links: HashMap::new(),
            transactions: HashMap::new(),
            watched,
            requests: HashMap::new(),
            log,
        }
    }

    /// `kept` is there for the callbacks of this connection, and dropped after the last.
    pub fn with_kept(mut self, kept: Arc<dyn Any + Send + Sync>) -> Self {
        self.kept = Some(kept);
        self
    }

    /// Text frames are for the host to answer, as the capabilities `names` say.
    pub fn with_text(mut self, names: Vec<String>) -> Self {
        self.text = names;
        self
    }

    /// Those of `with_text` that the client has been granted.
    pub fn text(&self) -> &[String] {
        if self.greeted { &self.text } else { &[] }
    }

    fn scope(&self) -> Scope {
        Scope { context: Arc::clone(&self.context), memory: Arc::clone(&self.memory) as _, kept: self.kept.clone() }
    }

    fn cancel_request(&mut self, key: (i64, i64)) {
        let Some(request) = self.requests.remove(&key) else {
            return;
        };
        if request.task.is_finished() {
            return;
        }
        request.task.abort();
        let (ns, id) = key;
        let _ = self.outbound.send(encode(
            vec![("t", FT_RESP_END.into()), ("id", id.into()), ("ns", ns.into()), ("cancelled", true.into())],
            &[],
        ));
    }

    /// `CANCEL {ns, id: 0}`: the session ends without a reply, and with it everything it runs.
    fn close_session(&mut self, ns: i64) {
        if let Some(opening) = self.opening.remove(&ns) {
            *opening.answer.lock().expect("answer lock poisoned") = Answer::Unwanted;
            opening.task.abort();
        }
        self.sessions.remove(&ns);
        self.attached.lock().expect("attached lock poisoned").remove(&ns);
        self.requests.retain(|&(request_ns, _), request| {
            if request_ns == ns {
                request.task.abort();
            }
            request_ns != ns
        });
        self.links.retain(|&(link_ns, link), state| {
            if link_ns == ns {
                state.close();
                state.transaction.links().remove(&(link_ns, link));
            }
            link_ns != ns
        });
    }

    pub fn receive(&mut self, raw: &[u8]) -> Reply {
        let reply = self.answer(raw);
        if let Err((_, error)) = &reply {
            self.log.end(Outcome::Error, Some(error.to_string()));
        }
        reply
    }

    fn answer(&mut self, raw: &[u8]) -> Reply {
        let (header, body) = match decode(raw) {
            Ok(decoded) => decoded,
            Err(e) if !self.greeted => return Err((vec![hello_err("IOException", &e.to_string())], e.into())),
            Err(e) => return Err((Vec::new(), e.into())),
        };
        if !self.greeted {
            return self.hello(&header);
        }
        self.take_up_opened();
        // Rows keep to the limit: only frames without any, which the client has left unread, go this far past it.
        if self.memory.reserved() / 2 > self.memory.client_limit() {
            return Err((Vec::new(), ProtocolError::NotReading));
        }
        Ok(match header.frame_type() {
            FT_HELLO => vec![hello_err("IOException", "second FT_HELLO on this connection")],
            FT_OPEN => self.open(&header).into_iter().collect(),
            FT_PING => {
                let mut pong = vec![("t", FT_PONG.into())];
                if let Some(id) = header.int("id") {
                    pong.push(("id", id.into()));
                }
                vec![encode(pong, &[])]
            }
            FT_REQ => self.logged_request(&header),
            FT_CREDIT => {
                let key = (header.int("ns").unwrap_or(0), header.int("id").unwrap_or(0));
                if let Some(request) = self.requests.get(&key) {
                    top_up(&request.credits, header.int("n").unwrap_or(0));
                }
                Vec::new()
            }
            FT_CANCEL => {
                let ns = header.int("ns").unwrap_or(0);
                match header.int("id").unwrap_or(0) {
                    0 => self.close_session(ns),
                    id => self.cancel_request((ns, id)),
                }
                Vec::new()
            }
            FT_PONG => Vec::new(),
            FT_LINK_OPEN | FT_LINK_CANCEL | FT_LINK_CLOSE | FT_STREAM_DATA | FT_STREAM_END | FT_STREAM_CREDIT => {
                self.link_frame(&header, body).map_err(|e| (Vec::new(), e))?;
                Vec::new()
            }
            t => return Err((Vec::new(), ProtocolError::UnexpectedFrame(t))),
        })
    }

    fn link_frame(&mut self, header: &Header, body: &[u8]) -> Result<(), ProtocolError> {
        let ns = header.int("ns").unwrap_or(0);
        let link = header.int("link").unwrap_or(0);
        if !self.sessions.contains_key(&ns) {
            return Err(ProtocolError::UnknownSession(ns));
        }
        let key = (ns, link);
        if header.frame_type() == FT_LINK_OPEN {
            if self.links.contains_key(&key) {
                return Err(ProtocolError::DuplicateLink { ns, link });
            }
            if self.links.len() >= MAX_KNOWN_LINKS {
                return Err(ProtocolError::TooManyLinks);
            }
            let open = self.links.values_mut().filter_map(|state| {
                state.settle();
                (!matches!(state.phase, Phase::Ended)).then_some(())
            });
            if open.count() >= MAX_LINKS {
                self.links.insert(key, LinkState::new(&self.outbound, Arc::default()));
                let refusal = format!("too many links open on this connection (limit {MAX_LINKS})");
                self.end_link(key, LinkError::invalid_input(refusal));
                return Ok(());
            }
            let transaction = match header.str("txn") {
                Some(txn) => self.transaction_of(txn),
                None => self.new_transaction(),
            };
            let state = LinkState::new(&self.outbound, transaction);
            let open =
                OpenLink { outbound: state.outbound.clone(), partial: Arc::clone(&state.partial), running: None };
            state.transaction.links().insert(key, open);
            self.links.insert(key, state);
            return Ok(());
        }
        let Some(state) = self.links.get_mut(&key) else {
            return Err(ProtocolError::UnknownLink { ns, link });
        };
        state.settle();
        match header.frame_type() {
            FT_LINK_CLOSE => {
                if let Some(state) = self.links.remove(&key) {
                    state.close();
                    state.transaction.links().remove(&key);
                }
            }
            FT_LINK_CANCEL => match std::mem::take(&mut state.phase) {
                Phase::Running(task) if task.is_finished() => state.phase = Phase::Ended,
                Phase::Running(task) => {
                    state.transaction.log.end(Ending::rolled_back(Outcome::Cancelled, None));
                    task.abort();
                    self.end_link(key, LinkError::interrupted("cancelled"));
                }
                Phase::Open => {
                    state.transaction.log.end(Ending::rolled_back(Outcome::Cancelled, None));
                    self.end_link(key, LinkError::interrupted("cancelled"));
                }
                Phase::Ended => state.phase = Phase::Ended,
            },
            FT_STREAM_CREDIT => {
                let stream = header.int("stream").unwrap_or(0);
                if let Some(credits) = state.credits.get(&stream) {
                    top_up(credits, header.int("n").unwrap_or(0));
                }
            }
            FT_STREAM_END => {
                let stream = header.int("stream").unwrap_or(0);
                if into_far(stream)
                    && let Some(incoming) = &state.incoming
                {
                    let _ = incoming.send(Incoming::End { stream });
                }
            }
            FT_STREAM_DATA => {
                let stream = header.int("stream").unwrap_or(0);
                if matches!(state.phase, Phase::Ended) {
                    return Ok(());
                }
                let most = if into_far(stream) { self.memory.client_limit() / 2 } else { MAX_CONTROL_BYTES };
                let mut more = body.len();
                let partials = Arc::clone(&state.partial);
                let mut partials = partials.lock().expect("partial lock poisoned");
                let (partial, held) = partials.entry(stream).or_insert_with(|| {
                    more += PARTIAL_BYTES;
                    let memory = Arc::clone(&self.memory) as Arc<dyn MemoryPool>;
                    (Vec::new(), MemoryConsumer::new("frame").register(&memory))
                });
                if partial.len() + body.len() > most {
                    let refusal = format!("a frame is larger than {} MB: send fewer rows at a time", most >> 20);
                    drop(partials);
                    self.fail_link(key, LinkError::invalid_input(refusal));
                    return Ok(());
                }
                if let Err(error) = held.try_grow(more) {
                    drop(partials);
                    self.fail_link(key, error.into());
                    return Ok(());
                }
                partial.extend_from_slice(body);
                if header.bool("fin") != Some(true) {
                    return Ok(());
                }
                let (payload, held) = partials.remove(&stream).expect("just added to");
                drop(partials);
                if into_far(stream) {
                    let mut uncredited = state.uncredited.lock().expect("uncredited lock poisoned");
                    let frames = uncredited.entry(stream).or_default();
                    *frames += 1;
                    if *frames > DEFAULT_BATCH_CREDITS {
                        return Err(ProtocolError::NoCredit { link, stream });
                    }
                    drop(uncredited);
                    if let Some(incoming) = &state.incoming {
                        let _ = incoming.send(Incoming::Data { stream, payload, held });
                    }
                    return Ok(());
                }
                // Near's reports on far → near streams carry nothing far needs.
                if stream != CONTROL_STREAM {
                    return Ok(());
                }
                match state.phase {
                    Phase::Open => self.control(key, &payload),
                    Phase::Running(_) => {
                        self.fail_link(key, LinkError::invalid_input("control frame while a statement runs"));
                    }
                    Phase::Ended => {}
                }
            }
            _ => unreachable!("dispatched by receive"),
        }
        Ok(())
    }

    fn new_transaction(&self) -> Arc<ClientTransaction> {
        let transaction = Arc::default();
        self.watched.add(&transaction);
        transaction
    }

    fn transaction_of(&mut self, txn: &str) -> Arc<ClientTransaction> {
        self.transactions.retain(|_, transaction| transaction.strong_count() > 0);
        if let Some(transaction) = self.transactions.get(txn).and_then(Weak::upgrade) {
            return transaction;
        }
        let transaction = self.new_transaction();
        self.transactions.insert(txn.to_owned(), Arc::downgrade(&transaction));
        transaction
    }

    fn end_link(&mut self, key: (i64, i64), error: LinkError) {
        if let Some(state) = self.links.get_mut(&key)
            && matches!(state.phase, Phase::Open)
        {
            state.phase = Phase::Ended;
            state.partial.lock().expect("partial lock poisoned").clear();
            state.transaction.transactions.roll_back();
            state.incoming = None;
            state.transaction.log.end(Ending::rolled_back(Outcome::Error, Some(error.message.clone())));
            state.outbound.end(link_end(key.0, key.1, Some(&error)));
        }
    }

    /// `end_link`, whatever the link is running.
    fn fail_link(&mut self, key: (i64, i64), error: LinkError) {
        if let Some(state) = self.links.get_mut(&key)
            && let Phase::Running(task) = &state.phase
        {
            state.transaction.log.end(Ending::rolled_back(Outcome::Error, Some(error.message.clone())));
            task.abort();
            state.phase = Phase::Open;
        }
        self.end_link(key, error);
    }

    fn control(&mut self, key: (i64, i64), payload: &[u8]) {
        let header = match control_header(payload) {
            Ok(header) => header,
            Err(error) => return self.end_link(key, error),
        };
        let scope = self.scope();
        if header == CROSSING_COMMIT || header == CROSSING_ROLLBACK {
            let state = self.links.get_mut(&key).expect("checked by link_frame");
            let Ok(busy) = state.transaction.work() else {
                return;
            };
            let transactions = Arc::clone(&state.transaction.transactions);
            let transaction = Arc::clone(&state.transaction);
            let commits = header == CROSSING_COMMIT;
            state.done = Arc::default();
            state.link_ended.store(true, Ordering::SeqCst);
            let outbound = state.outbound.clone();
            let (ns, link) = key;
            state.phase = Phase::Running(self.runtime.spawn(context::scope(scope, async move {
                let _busy = busy;
                let done = if commits { commit(&transactions).await } else { Ok(()) };
                if !commits || done.is_err() {
                    transactions.roll_back();
                }
                transaction.log.end(match &done {
                    Ok(()) if commits => Ending::committed(),
                    Ok(()) => Ending::rolled_back(Outcome::Ok, None),
                    Err(error) => {
                        Ending { verb: "commit", outcome: Outcome::Error, error: Some(error.message.clone()) }
                    }
                });
                let reply = match done {
                    Ok(()) => CROSSING_DONE.to_owned(),
                    Err(error) => control_error(&error),
                };
                for frame in stream_data_frames(ns, link, CONTROL_STREAM, &stream_payload(&reply, &[])) {
                    let _ = outbound.send(frame);
                }
                let _ = outbound.send(stream_end(ns, link, CONTROL_STREAM));
                outbound.end(link_end(ns, link, None));
            })));
            return;
        }
        let frame = match parse_plan_frame(header) {
            Ok(Some(frame)) => frame,
            Ok(None) => {
                let first = header.lines().next().unwrap_or_default();
                return self
                    .end_link(key, LinkError::not_implemented(format!("n6k-fusion does not serve {first} yet")));
            }
            Err(error) => return self.end_link(key, error),
        };
        if let Err(error) = self.refresh_sessions() {
            return self.end_link(key, LinkError::permission(error));
        }
        let (ns, link) = key;
        let session = &self.sessions[&ns];
        if let Some(why) = session.gone.clone() {
            return self.end_link(key, LinkError::invalid_input(why));
        }
        let (catalog, database) = (session.name.clone(), Arc::clone(&session.database));
        let mut others: Vec<(String, Arc<dyn Database>)> = Vec::new();
        for other in self.sessions.values() {
            if other.gone.is_none() && other.name != catalog && !others.iter().any(|(name, _)| *name == other.name) {
                others.push((other.name.clone(), Arc::clone(&other.database)));
            }
        }
        let mut credits = Vec::new();
        let state = self.links.get_mut(&key).expect("checked by link_frame");
        for &slice in &frame.slices {
            for k in 0..frame.streams {
                let semaphore = Arc::new(Semaphore::new(DEFAULT_BATCH_CREDITS as usize));
                state.credits.insert(slice_stream(slice, false, k), Arc::clone(&semaphore));
                if k == 0 {
                    credits.push(semaphore);
                }
            }
        }
        let (incoming, incoming_rx) = unbounded_channel();
        let Ok(busy) = state.transaction.work() else {
            return;
        };
        state.incoming = Some(incoming);
        state.done = Arc::default();
        state.uncredited = Arc::default();
        state.transaction.log.start(&self.served.events, &self.context);
        let facts = Arc::<Facts>::default();
        let mut entry = self.served.events.start(Kind::Statement, &self.context);
        entry.note(|event| event.catalog = Some(catalog.clone()));
        let logged = Logged { entry, facts: Arc::clone(&facts), transaction: Arc::clone(&state.transaction) };
        let statement = Statement {
            ns,
            link,
            catalog,
            database,
            others,
            frame,
            credits,
            incoming: incoming_rx,
            uncredited: Arc::clone(&state.uncredited),
            transactions: Arc::clone(&state.transaction.transactions),
            transaction: Arc::clone(&state.transaction),
            _busy: busy,
            facts: Arc::clone(&facts),
            continues: std::mem::replace(&mut state.used, true),
            wrote: AtomicBool::new(false),
            link_ended: Arc::clone(&state.link_ended),
            done: Arc::clone(&state.done),
            outbound: state.outbound.clone(),
        };
        let task = self.runtime.spawn(context::scope(scope, statement.run(logged)));
        if let Some(open) = state.transaction.links().get_mut(&key) {
            open.running = Some(task.abort_handle());
        }
        state.phase = Phase::Running(task);
    }

    fn hello(&mut self, header: &Header) -> Reply {
        if let Err(message) = check_hello(header) {
            return Err((vec![hello_err("IOException", &message)], ProtocolError::HandshakeRejected));
        }
        self.served.connected(&self.attached, Arc::clone(&self.context), self.outbound.clone());
        self.greeted = true;
        let offered = header.strings("capabilities");
        let mut caps = intersect(&offered, SERVER_HELLO_CAPS);
        self.text.retain(|name| offered.contains(name));
        caps.extend(self.text.iter().cloned());
        Ok(vec![encode(
            vec![
                ("t", FT_HELLO_ACK.into()),
                ("protocol_version", PROTOCOL_VERSION.into()),
                ("capabilities", strings(&caps)),
            ],
            &[],
        )])
    }

    /// Takes up what is served now in place of each session's database, where that has been replaced or removed.
    fn refresh_sessions(&mut self) -> Result<(), String> {
        for session in self.sessions.values_mut() {
            let now = self.served.entry(&session.name);
            if now.as_ref().is_some_and(|now| Arc::ptr_eq(now, &session.source)) {
                continue;
            }
            let name = &session.name;
            let Some(source) = self.served.get(name, &self.context) else {
                session.gone = Some(not_served(name));
                continue;
            };
            session.gone = match &source.state {
                State::Opening => Some(format!("{name} is not open yet")),
                State::Failed(why) => Some(why.clone()),
                State::Open(database) => {
                    session.database = bound(database, &self.context).map_err(|e| format!("{name}: {e}"))?;
                    session.source = source;
                    None
                }
            };
        }
        Ok(())
    }

    fn take_up_opened(&mut self) {
        let sessions = &mut self.sessions;
        self.opening.retain(|ns, opening| {
            let mut answer = opening.answer.lock().expect("answer lock poisoned");
            let Answer::Sent(session) = &mut *answer else {
                return true;
            };
            sessions.extend(session.take().map(|session| (*ns, session)));
            false
        });
    }

    fn open(&mut self, header: &Header) -> Option<Vec<u8>> {
        let ns = header.int("ns").unwrap_or(0);
        if ns == 0 {
            return Some(open_err(ns, "ns 0 is reserved"));
        }
        let Some(catalog) = header.str("catalog") else {
            return Some(open_err(ns, "FT_OPEN has no catalog"));
        };
        if self.sessions.contains_key(&ns) || self.opening.contains_key(&ns) {
            return Some(open_err(ns, "ns is already open"));
        }
        let asked = Asked {
            ns,
            catalog: catalog.to_owned(),
            capabilities: intersect(&header.strings("capabilities"), SERVER_OPEN_CAPS),
            served: Arc::clone(&self.served),
            context: Arc::clone(&self.context),
            attached: Arc::clone(&self.attached),
            outbound: self.outbound.clone(),
        };
        if let Some(settled) = asked.settled() {
            let (session, frame) = asked.answer(settled);
            if let Some(session) = session {
                self.attached.lock().expect("attached lock poisoned").insert(ns, session.name.clone());
                self.sessions.insert(ns, session);
            }
            return Some(frame);
        }
        if self.opening.len() >= MAX_OPENING {
            return Some(open_err(
                ns,
                &format!("too many databases to wait for on this connection (limit {MAX_OPENING})"),
            ));
        }
        // Sent here, so that nothing the task sends comes before it.
        let _ = self.outbound.send(open_pending(ns, catalog));
        let answer = Arc::new(Mutex::new(Answer::Waiting));
        let task = self.runtime.spawn(asked.wait(Arc::clone(&answer)));
        self.opening.insert(ns, Opening { task, answer });
        None
    }

    fn call_rpc(&mut self, header: &Header, id: i64, ns: i64) -> Vec<Vec<u8>> {
        self.requests.retain(|_, request| !request.task.is_finished());
        if self.requests.contains_key(&(ns, id)) {
            return vec![err(id, ns, "InvalidInputException", &format!("request {id} is still running"))];
        }
        if self.requests.len() >= MAX_CONCURRENT_REQS as usize {
            let refusal = format!("too many concurrent requests on this connection (limit {MAX_CONCURRENT_REQS})");
            return vec![err(id, ns, "IOException", &refusal)];
        }
        let Some(function_name) = header.str("function") else {
            return vec![err(id, ns, "InvalidInputException", "RPC_SCALAR needs a function")];
        };
        let schema = header.str("schema").unwrap_or("main");
        let args = match header.get("args") {
            Some(Value::Array(args)) => args.as_slice(),
            _ => &[],
        };
        let named = match header.get("named") {
            Some(Value::Map(named)) => named.as_slice(),
            _ => &[],
        };
        let call = {
            let Some(rpc) = self.sessions[&ns].database.rpc(schema, function_name) else {
                return vec![err(
                    id,
                    ns,
                    "CatalogException",
                    &format!("Table Function with name {schema}.{function_name} does not exist!"),
                )];
            };
            match bind_arguments(function_name, &rpc, args, named) {
                Ok(bound) => Call {
                    ns,
                    id,
                    function_name: function_name.to_owned(),
                    function: Arc::clone(&rpc.function),
                    args: bound,
                    credits: Arc::new(Semaphore::new(DEFAULT_BATCH_CREDITS as usize)),
                    outbound: self.outbound.clone(),
                },
                Err(error) => return vec![err(id, ns, error.exception_type, &error.message)],
            }
        };
        let credits = Arc::clone(&call.credits);
        let mut entry = self.served.events.start(Kind::Request, &self.context);
        entry.note(|event| {
            event.verb = verb_of(OP_RPC_SCALAR);
            event.catalog = Some(self.sessions[&ns].name.clone());
            event.tables = asked_of(header, event.catalog.as_deref());
        });
        let task = self.runtime.spawn(context::scope(self.scope(), call.run(entry)));
        self.requests.insert((ns, id), InFlight { credits, task });
        Vec::new()
    }

    /// An RPC that runs is logged when it ends (`Call`), and the rest here.
    fn logged_request(&mut self, header: &Header) -> Vec<Vec<u8>> {
        if !self.served.events.wanted() {
            return self.request(header);
        }
        let mut entry = self.served.events.start(Kind::Request, &self.context);
        let session = self.sessions.get(&header.int("ns").unwrap_or(0));
        let catalog = session.map(|session| session.name.clone());
        let replies = self.request(header);
        let op = header.int("op");
        if op == Some(OP_RPC_SCALAR) && replies.is_empty() {
            entry.forget();
            return replies;
        }
        entry.note(|event| {
            event.verb = op.and_then(verb_of);
            event.tables = asked_of(header, catalog.as_deref());
            event.catalog = catalog;
        });
        let refused = replies.first().and_then(|frame| decode(frame).ok()).filter(|(h, _)| h.frame_type() == FT_ERR);
        match refused {
            Some((header, _)) => {
                entry.end(Outcome::Error, Some(header.str("exception_message").unwrap_or_default().to_owned()));
            }
            None => entry.end(Outcome::Ok, None),
        }
        replies
    }

    fn request(&mut self, header: &Header) -> Vec<Vec<u8>> {
        let id = header.int("id").unwrap_or(0);
        if header.int("op") == Some(OP_CATALOG_LIST) {
            let names: Vec<String> = self.served.names(&self.context);
            return vec![
                encode(vec![("t", FT_RESP_CHUNK.into()), ("id", id.into()), ("catalogs", strings(&names))], &[]),
                encode(vec![("t", FT_RESP_END.into()), ("id", id.into())], &[]),
            ];
        }
        let ns = header.int("ns").unwrap_or(0);
        if !self.sessions.contains_key(&ns) {
            return vec![err(id, ns, "IOException", &format!("ns {ns} is not open"))];
        }
        if let Err(error) = self.refresh_sessions() {
            return vec![err(id, ns, "PermissionException", &error)];
        }
        if let Some(why) = &self.sessions[&ns].gone {
            return vec![err(id, ns, "IOException", why)];
        }
        if header.int("op") == Some(OP_RPC_SCALAR) {
            return self.call_rpc(header, id, ns);
        }
        let catalog = Arc::clone(&self.sessions[&ns].database);
        match header.int("op") {
            Some(OP_SCHEMA_LIST) => vec![
                encode(
                    vec![
                        ("t", FT_RESP_CHUNK.into()),
                        ("id", id.into()),
                        ("ns", ns.into()),
                        ("schemas", strings(&catalog.schemas())),
                    ],
                    &[],
                ),
                resp_end(id, ns),
            ],
            Some(OP_TABLES_LIST) => {
                let only = header.str("schema");
                let tables: Vec<Value> = catalog
                    .tables()
                    .into_iter()
                    .filter(|table| only.is_none_or(|o| o == table.schema))
                    .map(|table| {
                        map(vec![
                            ("schema", table.schema.as_str().into()),
                            ("name", table.name.as_str().into()),
                            ("verbs", strings(&table.verbs)),
                            ("primary_keys", strings(&table.primary_keys)),
                            ("not_null", Value::Array(Vec::new())),
                            ("row_ids", table.row_ids.into()),
                            ("unique_keys", Value::Array(table.unique_keys.iter().map(|k| strings(k)).collect())),
                            ("comment", Value::Nil),
                            ("column_comments", Value::Map(Vec::new())),
                        ])
                    })
                    .collect();
                let schemas: Vec<Value> = catalog
                    .schemas()
                    .into_iter()
                    .filter(|schema| only.is_none_or(|o| o == schema))
                    .map(|schema| {
                        map(vec![("name", schema.into()), ("verbs", Value::Array(Vec::new())), ("comment", Value::Nil)])
                    })
                    .collect();
                let rpcs: Vec<(String, String, Arc<Rpc>)> =
                    catalog.rpcs().into_iter().filter(|(schema, _, _)| only.is_none_or(|o| o == schema)).collect();
                let mut chunk = vec![
                    ("t", FT_RESP_CHUNK.into()),
                    ("id", id.into()),
                    ("ns", ns.into()),
                    ("tables", Value::Array(tables)),
                    ("schemas", Value::Array(schemas)),
                    ("functions", Value::Array(rpcs.iter().map(|(s, n, r)| function_row(s, n, r)).collect())),
                ];
                if header.bool("table_functions") == Some(true) {
                    let rows = rpcs.iter().map(|(s, n, r)| table_function_row(s, n, r)).collect();
                    chunk.push(("table_functions", Value::Array(rows)));
                }
                vec![encode(chunk, &[]), resp_end(id, ns)]
            }
            Some(OP_TABLE_SCHEMA) => {
                let (Some(schema), Some(name)) = (header.str("schema"), header.str("table")) else {
                    return vec![err(id, ns, "InvalidInputException", "TABLE_SCHEMA needs schema and table")];
                };
                match catalog.table(schema, name) {
                    Some(table) => vec![
                        encode(
                            vec![("t", FT_RESP_SCHEMA.into()), ("id", id.into()), ("ns", ns.into())],
                            &table.schema_ipc,
                        ),
                        resp_end(id, ns),
                    ],
                    None => vec![err(
                        id,
                        ns,
                        "CatalogException",
                        &format!("Table with name {schema}.{name} does not exist!"),
                    )],
                }
            }
            Some(OP_HAS_FUNCTION) => match header.str("name") {
                Some(name) if !name.is_empty() => vec![encode(
                    vec![
                        ("t", FT_RESP_END.into()),
                        ("id", id.into()),
                        ("ns", ns.into()),
                        ("exists", catalog.has_function(name, &header.strings("args")).into()),
                    ],
                    &[],
                )],
                _ => vec![err(id, ns, "InvalidInputException", "HAS_FUNCTION needs a function name")],
            },
            op => vec![err(
                id,
                ns,
                "NotImplementedException",
                &format!("op {} is not served", op.map_or("<none>".into(), |o| o.to_string())),
            )],
        }
    }
}
