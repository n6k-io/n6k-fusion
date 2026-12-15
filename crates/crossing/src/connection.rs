use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Weak};

use rmpv::Value;
use tokio::runtime::Handle;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use n6k_fusion_core::context::{self, Context};
use n6k_fusion_core::database::{Database, Rpc};
use crate::frame::*;
use n6k_fusion_core::transaction::Transactions;
use crate::served::{Attached, Served};
use crate::rpc::{Call, bind_arguments};
use crate::error::LinkError;
use crate::pending::{Pending, commit};
use crate::statement::Statement;
use crate::stream::{
    CONTROL_STREAM, CROSSING_COMMIT, CROSSING_DONE, CROSSING_ROLLBACK, Incoming, Outbound, control_error, into_far,
    link_end, parse_plan_frame, slice_stream, stream_data_frames, stream_end, stream_payload,
};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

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

#[derive(Default)]
struct LinkState {
    partial: HashMap<i64, Vec<u8>>,
    credits: HashMap<i64, Arc<Semaphore>>,
    phase: Phase,
    /// The running statement's near → far rows.
    incoming: Option<UnboundedSender<Incoming>>,
    pending: Pending,
    transactions: Arc<Transactions>,
    /// A statement has run on the link.
    used: bool,
    link_ended: Arc<AtomicBool>,
}

impl LinkState {
    /// The client is done with the link: if its transaction was not, that rolls back.
    fn close(&self) {
        if let Phase::Running(task) = &self.phase {
            task.abort();
        }
        if !matches!(self.phase, Phase::Ended) && !self.link_ended.load(Ordering::SeqCst) {
            self.transactions.roll_back();
        }
    }

    /// A finished task leaves the link open for its next statement, unless it ended the link.
    fn settle(&mut self) {
        if let Phase::Running(task) = &self.phase
            && task.is_finished()
        {
            self.incoming = None;
            self.phase = if self.link_ended.load(Ordering::SeqCst) {
                Phase::Ended
            } else {
                Phase::Open
            };
        }
    }
}

/// Synchronous replies come back from `receive`; everything a link sends goes to
/// `outbound`, in order, from the link's own task.
pub struct Connection {
    served: Arc<Served>,
    /// What `served` tells the client of changes to.
    attached: Attached,
    /// From the host that accepted the socket: who the client is.
    context: Context,
    runtime: Handle,
    outbound: Outbound,
    greeted: bool,
    sessions: BTreeMap<i64, Session>,
    links: HashMap<(i64, i64), LinkState>,
    /// By the `txn` its links were opened with.
    transactions: HashMap<String, Weak<Transactions>>,
    requests: HashMap<(i64, i64), InFlight>,
}

struct InFlight {
    credits: Arc<Semaphore>,
    task: JoinHandle<()>,
}

/// An `OPEN`ed `ns`: the database its catalog name named.
struct Session {
    name: String,
    /// As served when `database` was bound from it.
    source: Arc<dyn Database>,
    /// For this connection's context.
    database: Arc<dyn Database>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        for state in self.links.values() {
            if let Phase::Running(task) = &state.phase {
                task.abort();
            }
        }
        for request in self.requests.values() {
            request.task.abort();
        }
    }
}

fn intersect(offered: &[String], ours: &[&str]) -> Vec<String> {
    ours.iter().filter(|c| offered.iter().any(|o| o == *c)).map(|c| (*c).to_owned()).collect()
}

fn hello_err(message: &str) -> Vec<u8> {
    encode(
        vec![
            ("t", FT_HELLO_ERR.into()),
            ("exception_type", "IOException".into()),
            ("exception_message", message.into()),
        ],
        &[],
    )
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
        (
            "parameter_types",
            strings(&rpc.params.iter().map(|p| p.type_name.as_str()).collect::<Vec<_>>()),
        ),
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
            Value::Array(vec![map(vec![
                ("params", Value::Array(params)),
                ("options", Value::Array(Vec::new())),
            ])]),
        ),
    ])
}

fn resp_end(id: i64, ns: i64) -> Vec<u8> {
    encode(vec![("t", FT_RESP_END.into()), ("id", id.into()), ("ns", ns.into())], &[])
}

impl Connection {
    pub fn new(served: Arc<Served>, context: Context, runtime: Handle, outbound: Outbound) -> Self {
        let attached = Attached::default();
        served.connected(&attached, outbound.clone());
        Self {
            served,
            attached,
            context,
            runtime,
            outbound,
            greeted: false,
            sessions: BTreeMap::new(),
            links: HashMap::new(),
            transactions: HashMap::new(),
            requests: HashMap::new(),
        }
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
            vec![
                ("t", FT_RESP_END.into()),
                ("id", id.into()),
                ("ns", ns.into()),
                ("cancelled", true.into()),
            ],
            &[],
        ));
    }

    /// `CANCEL {ns, id: 0}`: the session ends without a reply, and with it everything it runs.
    fn close_session(&mut self, ns: i64) {
        self.sessions.remove(&ns);
        self.attached.lock().expect("attached lock poisoned").remove(&ns);
        self.requests.retain(|&(request_ns, _), request| {
            if request_ns == ns {
                request.task.abort();
            }
            request_ns != ns
        });
        self.links.retain(|&(link_ns, _), state| {
            if link_ns == ns {
                state.close();
            }
            link_ns != ns
        });
    }

    pub fn receive(&mut self, raw: &[u8]) -> Reply {
        let (header, body) = match decode(raw) {
            Ok(decoded) => decoded,
            Err(e) if !self.greeted => return Err((vec![hello_err(&e.to_string())], e.into())),
            Err(e) => return Err((Vec::new(), e.into())),
        };
        if !self.greeted {
            return self.hello(&header);
        }
        Ok(match header.frame_type() {
            FT_HELLO => vec![hello_err("second FT_HELLO on this connection")],
            FT_OPEN => vec![self.open(&header)],
            FT_PING => {
                let mut pong = vec![("t", FT_PONG.into())];
                if let Some(id) = header.int("id") {
                    pong.push(("id", id.into()));
                }
                vec![encode(pong, &[])]
            }
            FT_REQ => self.request(&header),
            FT_CREDIT => {
                let key = (header.int("ns").unwrap_or(0), header.int("id").unwrap_or(0));
                if let Some(request) = self.requests.get(&key) {
                    request.credits.add_permits(header.int("n").unwrap_or(0).max(0) as usize);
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
            let transactions = match header.str("txn") {
                Some(txn) => self.transactions_of(txn),
                None => Arc::default(),
            };
            self.links.insert(key, LinkState { transactions, ..LinkState::default() });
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
                }
            }
            FT_LINK_CANCEL => match std::mem::take(&mut state.phase) {
                Phase::Running(task) if task.is_finished() => state.phase = Phase::Ended,
                Phase::Running(task) => {
                    task.abort();
                    self.end_link(key, LinkError::interrupted("cancelled"));
                }
                Phase::Open => self.end_link(key, LinkError::interrupted("cancelled")),
                Phase::Ended => state.phase = Phase::Ended,
            },
            FT_STREAM_CREDIT => {
                let stream = header.int("stream").unwrap_or(0);
                let n = header.int("n").unwrap_or(0).max(0) as usize;
                if let Some(credits) = state.credits.get(&stream) {
                    credits.add_permits(n);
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
                let partial = state.partial.entry(stream).or_default();
                partial.extend_from_slice(body);
                if header.bool("fin") != Some(true) {
                    return Ok(());
                }
                let payload = state.partial.remove(&stream).unwrap_or_default();
                if into_far(stream) {
                    if let Some(incoming) = &state.incoming {
                        let _ = incoming.send(Incoming::Data { stream, payload });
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
                        if let Phase::Running(task) = std::mem::take(&mut state.phase) {
                            task.abort();
                        }
                        self.end_link(key, LinkError::invalid_input("control frame while a statement runs"));
                    }
                    Phase::Ended => {}
                }
            }
            _ => unreachable!("dispatched by receive"),
        }
        Ok(())
    }

    fn transactions_of(&mut self, txn: &str) -> Arc<Transactions> {
        self.transactions.retain(|_, transactions| transactions.strong_count() > 0);
        if let Some(transactions) = self.transactions.get(txn).and_then(Weak::upgrade) {
            return transactions;
        }
        let transactions = Arc::default();
        self.transactions.insert(txn.to_owned(), Arc::downgrade(&transactions));
        transactions
    }

    fn end_link(&mut self, key: (i64, i64), error: LinkError) {
        if let Some(state) = self.links.get_mut(&key)
            && matches!(state.phase, Phase::Open)
        {
            state.phase = Phase::Ended;
            state.transactions.roll_back();
            let _ = self.outbound.send(link_end(key.0, key.1, Some(&error)));
        }
    }

    fn control(&mut self, key: (i64, i64), payload: &[u8]) {
        let header = match control_header(payload) {
            Ok(header) => header,
            Err(error) => return self.end_link(key, error),
        };
        if header == CROSSING_COMMIT || header == CROSSING_ROLLBACK {
            let state = self.links.get_mut(&key).expect("checked by link_frame");
            let pending = std::mem::take(&mut *state.pending.lock().expect("pending lock poisoned"));
            let transactions = Arc::clone(&state.transactions);
            let commits = header == CROSSING_COMMIT;
            state.link_ended.store(true, Ordering::SeqCst);
            let outbound = self.outbound.clone();
            let (ns, link) = key;
            state.phase = Phase::Running(self.runtime.spawn(context::scope(Arc::clone(&self.context), async move {
                let done = if commits { commit(pending, &transactions).await } else { Ok(()) };
                if !commits || done.is_err() {
                    transactions.roll_back();
                }
                let reply = match done {
                    Ok(()) => CROSSING_DONE.to_owned(),
                    Err(error) => control_error(&error),
                };
                for frame in stream_data_frames(ns, link, CONTROL_STREAM, &stream_payload(&reply, &[])) {
                    let _ = outbound.send(frame);
                }
                let _ = outbound.send(stream_end(ns, link, CONTROL_STREAM));
                let _ = outbound.send(link_end(ns, link, None));
            })));
            return;
        }
        let frame = match parse_plan_frame(header) {
            Ok(Some(frame)) => frame,
            Ok(None) => {
                let first = header.lines().next().unwrap_or_default();
                return self.end_link(key, LinkError::not_implemented(format!("n6k-fusion does not serve {first} yet")));
            }
            Err(error) => return self.end_link(key, error),
        };
        if let Err(error) = self.refresh_sessions() {
            return self.end_link(key, LinkError::permission(error));
        }
        let (ns, link) = key;
        let session = &self.sessions[&ns];
        let (catalog, database) = (session.name.clone(), Arc::clone(&session.database));
        let mut others: Vec<(String, Arc<dyn Database>)> = Vec::new();
        for other in self.sessions.values() {
            if other.name != catalog && !others.iter().any(|(name, _)| *name == other.name) {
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
        state.incoming = Some(incoming);
        let statement = Statement {
            ns,
            link,
            catalog,
            database,
            others,
            frame,
            credits,
            incoming: incoming_rx,
            pending: Arc::clone(&state.pending),
            transactions: Arc::clone(&state.transactions),
            continues: std::mem::replace(&mut state.used, true),
            wrote: AtomicBool::new(false),
            link_ended: Arc::clone(&state.link_ended),
            outbound: self.outbound.clone(),
        };
        state.phase = Phase::Running(self.runtime.spawn(context::scope(Arc::clone(&self.context), statement.run())));
    }

    fn hello(&mut self, header: &Header) -> Reply {
        let reject = |message: String| Err((vec![hello_err(&message)], ProtocolError::HandshakeRejected));
        if header.frame_type() != FT_HELLO {
            return reject("first frame must be FT_HELLO".into());
        }
        match header.int("protocol_version") {
            Some(PROTOCOL_VERSION) => {}
            Some(v) => return reject(format!("protocol_version {v} is not {PROTOCOL_VERSION}")),
            None => return reject("FT_HELLO has no protocol_version".into()),
        }
        self.greeted = true;
        let caps = intersect(&header.strings("capabilities"), SERVER_HELLO_CAPS);
        Ok(vec![encode(
            vec![
                ("t", FT_HELLO_ACK.into()),
                ("protocol_version", PROTOCOL_VERSION.into()),
                ("capabilities", strings(&caps)),
            ],
            &[],
        )])
    }

    fn bound(&self, source: &Arc<dyn Database>) -> Result<Arc<dyn Database>, String> {
        Ok(source.bind(&self.context)?.unwrap_or_else(|| Arc::clone(source)))
    }

    /// Takes up what is served now in place of each session's database, where that has been replaced.
    fn refresh_sessions(&mut self) -> Result<(), String> {
        let replaced: Vec<(i64, String, Arc<dyn Database>)> = self
            .sessions
            .iter()
            .filter_map(|(ns, session)| Some((*ns, session.name.clone(), self.served.get(&session.name)?)))
            .filter(|(ns, _, source)| !Arc::ptr_eq(source, &self.sessions[ns].source))
            .collect();
        for (ns, name, source) in replaced {
            let database = self.bound(&source).map_err(|e| format!("{name}: {e}"))?;
            self.sessions.insert(ns, Session { name, source, database });
        }
        Ok(())
    }

    fn open(&mut self, header: &Header) -> Vec<u8> {
        let ns = header.int("ns").unwrap_or(0);
        let open_err = |message: &str| {
            encode(
                vec![
                    ("t", FT_OPEN_ERR.into()),
                    ("ns", ns.into()),
                    ("exception_type", "IOException".into()),
                    ("exception_message", message.into()),
                ],
                &[],
            )
        };
        if ns == 0 {
            return open_err("ns 0 is reserved");
        }
        let Some(catalog) = header.str("catalog") else {
            return open_err("FT_OPEN has no catalog");
        };
        if self.sessions.contains_key(&ns) {
            return open_err("ns is already open");
        }
        let Some(source) = self.served.get(catalog) else {
            return open_err(&format!("this server has no database named {catalog}"));
        };
        let database = match self.bound(&source) {
            Ok(database) => database,
            Err(e) => return open_err(&format!("{catalog}: {e}")),
        };
        self.attached.lock().expect("attached lock poisoned").insert(ns, catalog.to_owned());
        self.sessions.insert(ns, Session { name: catalog.to_owned(), source, database });
        let caps = intersect(&header.strings("capabilities"), SERVER_OPEN_CAPS);
        encode(
            vec![
                ("t", FT_OPEN_ACK.into()),
                ("ns", ns.into()),
                ("max_concurrent_reqs", MAX_CONCURRENT_REQS.into()),
                ("default_batch_credits", DEFAULT_BATCH_CREDITS.into()),
                ("capabilities", strings(&caps)),
            ],
            &[],
        )
    }

    fn call_rpc(&mut self, header: &Header, id: i64, ns: i64) -> Vec<Vec<u8>> {
        self.requests.retain(|_, request| !request.task.is_finished());
        if self.requests.contains_key(&(ns, id)) {
            return vec![err(id, ns, "InvalidInputException", &format!("request {id} is still running"))];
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
                    returns: Arc::clone(&rpc.returns),
                    args: bound,
                    credits: Arc::new(Semaphore::new(DEFAULT_BATCH_CREDITS as usize)),
                    outbound: self.outbound.clone(),
                },
                Err(error) => return vec![err(id, ns, error.exception_type, &error.message)],
            }
        };
        let credits = Arc::clone(&call.credits);
        let task = self.runtime.spawn(context::scope(Arc::clone(&self.context), call.run()));
        self.requests.insert((ns, id), InFlight { credits, task });
        Vec::new()
    }

    fn request(&mut self, header: &Header) -> Vec<Vec<u8>> {
        let id = header.int("id").unwrap_or(0);
        if header.int("op") == Some(OP_CATALOG_LIST) {
            let names: Vec<String> = self.served.names();
            return vec![
                encode(
                    vec![("t", FT_RESP_CHUNK.into()), ("id", id.into()), ("catalogs", strings(&names))],
                    &[],
                ),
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
                            ("row_ids", false.into()),
                            ("unique_keys", Value::Array(Vec::new())),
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
                        map(vec![
                            ("name", schema.into()),
                            ("verbs", Value::Array(Vec::new())),
                            ("comment", Value::Nil),
                        ])
                    })
                    .collect();
                let rpcs: Vec<(String, String, Arc<Rpc>)> = catalog
                    .rpcs()
                    .into_iter()
                    .filter(|(schema, _, _)| only.is_none_or(|o| o == schema))
                    .collect();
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
