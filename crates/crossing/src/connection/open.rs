//! `OPEN`: the databases a connection has, and those it waits for.

use n6k_fusion_protocol::provider::Unbound;

use super::*;

/// An `OPEN` that waits for its database.
pub(super) struct Opening {
    pub(super) task: JoinHandle<()>,
    pub(super) answer: Arc<Mutex<Answer>>,
}

pub(super) enum Answer {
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

/// Why an `OPEN` is refused: the kind of exception, and what it says.
type Refused = (&'static str, String);

impl Asked {
    /// `None` while it is opening.
    fn settled(&self) -> Option<Result<Session, Refused>> {
        let name = &self.catalog;
        if name.is_empty() {
            let database = Arc::new(Core::default());
            return Some(Ok(Session { name: String::new(), source: None, database, gone: None }));
        }
        let Some(source) = self.served.get(name, &self.context) else {
            return Some(Err((IO, not_served(name))));
        };
        let database = match &source.state {
            State::Opening => return None,
            State::Failed(why) => return Some(Err((IO, why.clone()))),
            State::Open(database) => bound(database, &self.context),
        };
        Some(match database {
            Ok(database) => Ok(Session { name: name.clone(), source: Some(source), database, gone: None }),
            Err(Unbound { told, logged }) => {
                warn_aside(format!("a client may not open {name}: {logged}"));
                Err(("PermissionException", format!("{name}: {told}")))
            }
        })
    }

    /// The session, if there is one, and the frame that says so or why not.
    fn answer(&self, settled: Result<Session, Refused>) -> (Option<Session>, Vec<u8>) {
        let session = match settled {
            Ok(session) => session,
            Err((exception_type, why)) => return (None, open_err(self.ns, exception_type, &why)),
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
        let mut changes = self.served.subscribe_to_settled();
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

fn open_pending(ns: i64, catalog: &str) -> Vec<u8> {
    let message = format!("{catalog} is not open yet");
    encode(vec![("t", FT_OPEN_PENDING.into()), ("ns", ns.into()), ("message", message.into())], &[])
}

const IO: &str = "IOException";

fn open_err(ns: i64, exception_type: &str, message: &str) -> Vec<u8> {
    encode(
        vec![
            ("t", FT_OPEN_ERR.into()),
            ("ns", ns.into()),
            ("exception_type", exception_type.into()),
            ("exception_message", message.into()),
        ],
        &[],
    )
}

pub(super) fn bound(source: &Arc<dyn Provider>, context: &Context) -> Result<Arc<dyn Provider>, Unbound> {
    Ok(source.bind(context)?.unwrap_or_else(|| Arc::clone(source)))
}

pub(super) fn not_served(name: &str) -> String {
    format!("this server has no database named {name}")
}

impl Connection {
    pub(super) fn take_up_opened(&mut self) {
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

    pub(super) fn open(&mut self, header: &Header) -> Option<Vec<u8>> {
        let ns = header.int("ns").unwrap_or(0);
        if ns == 0 {
            return Some(open_err(ns, IO, "ns 0 is reserved"));
        }
        let Some(catalog) = header.str("catalog") else {
            return Some(open_err(ns, IO, "FT_OPEN has no catalog"));
        };
        if self.sessions.contains_key(&ns) || self.opening.contains_key(&ns) {
            return Some(open_err(ns, IO, "ns is already open"));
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
                IO,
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
}
