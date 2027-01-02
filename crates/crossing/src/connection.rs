mod link;
mod open;
mod request;
mod watching;

use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use rmpv::Value;
use tokio::runtime::Handle;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout_at};

use self::link::Link;
use self::open::{Answer, Opening, bound, not_served};
use self::watching::{Attached, Watching};
use crate::extension::{COMPAT_ESCAPE, COMPAT_SINGLE_ROWS};
use crate::frame::*;
use crate::rpc::{Answering, Call, bind_arguments};
use crate::sql::{Asked, Decided};
use crate::statement::Statement;
use crate::stream::{
    CONTROL_STREAM, CROSSING_COMMIT, CROSSING_DONE, CROSSING_ROLLBACK, Incoming, LinkOut, Outbound, QueuedFrame, Stage,
    Uncredited, carries_rows_to_far, control_error, link_end, parse_plan_frame, slice_stream, split_payload,
    stream_data_frames, stream_end, stream_payload,
};
use n6k_fusion_common::clock::Clock;
use n6k_fusion_common::context::{self, Context, Scope};
use n6k_fusion_common::memory::{ClientMemory, Reservation};
use n6k_fusion_core::Core;
use n6k_fusion_protocol::provider::Provider;
use n6k_fusion_serving::error::{LinkError, warn_aside};
use n6k_fusion_serving::event::{self, Ending, Facts, Kind, Outcome};
use n6k_fusion_serving::idle::{Busy, ClientTransaction, IdleWatcher};
use n6k_fusion_serving::places::Wants;
use n6k_fusion_serving::run::{Logged, commit};
use n6k_fusion_serving::served::{Served, ServedDatabase, State, Watcher};
use n6k_fusion_serving::sql::Sql;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

/// The most one frame of a plan may hold, however many pieces it comes in. One of rows may hold half of what its
/// client may use.
const MAX_CONTROL_BYTES: usize = 16 << 20;
/// What a frame in pieces takes besides them.
const PARTIAL_BYTES: usize = 256;
/// Links a socket may have and not close, those that have ended or were refused included.
const MAX_KNOWN_LINKS: usize = 4096;
/// The `ns` of what is asked on no session, whose frames say none.
pub const NO_SESSION: i64 = 0;
/// Databases that are not open yet, which a socket may wait for at once.
const MAX_OPENING: usize = 64;

const SERVER_HELLO_CAPS: &[&str] = &["crossing", CAP_ATTACHED_INVALIDATIONS];
const SERVER_OPEN_CAPS: &[&str] =
    &["catalog_plans", "has_function", "rpc_signatures", CAP_SUPPORTS, COMPAT_ESCAPE, COMPAT_SINGLE_ROWS];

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
    #[error("a control frame on link {link} while its transaction ends")]
    Ending { link: i64 },
    #[error("more than {DEFAULT_BATCH_CREDITS} frames without credit on stream {stream} of link {link}")]
    NoCredit { link: i64, stream: i64 },
    #[error("more than {MAX_KNOWN_LINKS} links that were not closed")]
    TooManyLinks,
    #[error("a cancel with no id")]
    CancelOfNothing,
    #[error("the client does not read what it is sent")]
    NotReading,
    #[error("link frame on ns {0}, which is not open")]
    UnknownSession(i64),
}

/// On `Err`, send the frames and then close the socket.
pub type Reply = Result<Vec<Vec<u8>>, (Vec<Vec<u8>>, ProtocolError)>;

/// Synchronous replies come back from `receive`; everything else goes to `outbound`, from several tasks.
pub struct Connection {
    served: Arc<Served>,
    /// What `served` tells the client of changes to.
    attached: Attached,
    /// Once greeted, what it is told by.
    watching: Option<Arc<dyn Watcher>>,
    /// From the host that accepted the socket: who the client is.
    context: Context,
    /// What the host keeps for it.
    kept: Option<Arc<dyn Any + Send + Sync>>,
    memory: Arc<ClientMemory>,
    wants: Wants,
    runtime: Handle,
    outbound: Outbound,
    greeted: bool,
    /// What the host answers text frames as, of `mcp` and `jsonrpc`; once greeted, those the client offered.
    text: Vec<String>,
    /// What reads the SQL the client sends; none is served without.
    sql: Option<Arc<dyn Sql>>,
    sessions: BTreeMap<i64, Session>,
    /// Of the databases open on the socket.
    core: Core,
    /// By the `ns` that waits for it.
    opening: BTreeMap<i64, Opening>,
    links: HashMap<link::Key, Link>,
    /// By the `txn` its links were opened with.
    transactions: HashMap<String, Weak<ClientTransaction>>,
    watched: IdleWatcher,
    requests: HashMap<(i64, i64), InFlight>,
    log: event::PendingEvent,
}

struct InFlight {
    credits: Arc<Semaphore>,
    decided: Arc<OnceLock<Decided>>,
    ended: Arc<AtomicBool>,
    task: JoinHandle<()>,
}

impl InFlight {
    fn is_over(&self) -> bool {
        self.ended.load(Ordering::SeqCst) || self.task.is_finished()
    }
}

/// An `OPEN`ed `ns`: the database its catalog name named.
struct Session {
    name: String,
    /// As served when `database` was bound from it.
    source: Arc<ServedDatabase>,
    /// For this connection's context.
    database: Arc<dyn Provider>,
    /// Why it is not there any more.
    gone: Option<String>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.log.end(Outcome::Ok, None);
        for link in self.links.values() {
            link.stop();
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

impl Connection {
    pub fn new(served: Arc<Served>, context: Context, runtime: Handle, outbound: UnboundedSender<QueuedFrame>) -> Self {
        let attached = Attached::default();
        let memory = Arc::new(ClientMemory::new(Arc::clone(&served.memory)));
        let outbound = Outbound::new(outbound, Arc::clone(&memory));
        let log = served.events.start(Kind::Connection, &context);
        let watched = IdleWatcher::new(served.idle_timeout, &runtime);
        Self {
            wants: served.parallel.wants(),
            served,
            attached,
            watching: None,
            context,
            kept: None,
            memory,
            runtime,
            outbound,
            greeted: false,
            text: Vec::new(),
            sql: None,
            sessions: BTreeMap::new(),
            core: Core::default(),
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

    /// Serves `QUERY` and `EXEC`, as `sql` reads them.
    pub fn with_sql(mut self, sql: Arc<dyn Sql>) -> Self {
        self.sql = Some(sql);
        self
    }

    /// Text frames are for the host to answer, as the capabilities `names` say.
    pub fn with_text_capabilities(mut self, names: Vec<String>) -> Self {
        self.text = names;
        self
    }

    /// Those of `with_text_capabilities` that the client has been granted.
    pub fn granted_text_capabilities(&self) -> &[String] {
        if self.greeted { &self.text } else { &[] }
    }

    /// For one statement.
    fn scope(&self) -> Scope {
        Scope {
            context: Arc::clone(&self.context),
            memory: Arc::clone(&self.memory),
            query_cores: self.served.query_cores,
            clock: Arc::new(Clock::new(self.served.query_time)),
            kept: self.kept.clone(),
        }
    }

    /// `CANCEL {ns, id: 0}`: the session ends without a reply, and with it everything it runs.
    fn close_session(&mut self, ns: i64) {
        if ns == NO_SESSION {
            return;
        }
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
        self.links.retain(|&(link_ns, _), state| {
            if link_ns == ns {
                state.close();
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
        if self.memory.used() / 2 > self.memory.client_limit() {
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
                match header.int("id") {
                    Some(0) => self.close_session(ns),
                    Some(id) => self.cancel_request((ns, id)),
                    None => return Err((Vec::new(), ProtocolError::CancelOfNothing)),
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

    fn hello(&mut self, header: &Header) -> Reply {
        if let Err(message) = check_hello(header) {
            return Err((vec![hello_err("IOException", &message)], ProtocolError::HandshakeRejected));
        }
        let offered = header.strings("capabilities");
        let mut caps = intersect(&offered, SERVER_HELLO_CAPS);
        let attached_invalidations = caps.iter().any(|cap| cap == CAP_ATTACHED_INVALIDATIONS);
        let watching: Arc<dyn Watcher> = Arc::new(Watching {
            attached: Arc::clone(&self.attached),
            context: Arc::clone(&self.context),
            outbound: self.outbound.clone(),
            attached_invalidations,
        });
        self.served.add_client(Arc::downgrade(&watching));
        self.watching = Some(watching);
        self.greeted = true;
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
                    session.database = bound(database, &self.context).map_err(|e| {
                        warn_aside(format!("a client may no longer use {name}: {}", e.logged));
                        format!("{name}: {}", e.told)
                    })?;
                    session.source = source;
                    None
                }
            };
        }
        Ok(())
    }
}
