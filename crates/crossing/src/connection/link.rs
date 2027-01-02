//! Links, each a transaction's: its statements, one at a time, then its end.

use std::sync::atomic::AtomicBool;

use n6k_fusion_serving::idle;
use tokio::task::AbortHandle;

use super::*;

/// `(ns, link)`
pub(super) type Key = (i64, i64);

/// Frames a client has sent part of, by stream.
type Partial = Arc<Mutex<HashMap<i64, (Vec<u8>, Reservation)>>>;

/// What ending a link takes.
struct OpenLink {
    key: Key,
    out: LinkOut,
    partial: Partial,
    running: Option<AbortHandle>,
}

impl idle::OpenLink for OpenLink {
    fn end_idle(&self, why: &LinkError) {
        if let Some(running) = &self.running {
            running.abort();
        }
        self.out.end(link_end(self.key.0, self.key.1, Some(why)));
        self.partial.lock().expect("partial lock poisoned").clear();
    }
}

pub(super) struct Link {
    key: Key,
    out: LinkOut,
    partial: Partial,
    credits: HashMap<i64, Arc<Semaphore>>,
    /// What it runs, and may have run.
    task: Option<JoinHandle<()>>,
    /// The running statement's near → far rows.
    incoming: Option<UnboundedSender<Incoming>>,
    uncredited: Uncredited,
    pub(super) transaction: Arc<ClientTransaction>,
    /// A statement has run on the link.
    used: bool,
}

impl Link {
    fn new(key: Key, outbound: &Outbound, transaction: Arc<ClientTransaction>) -> Self {
        Self {
            key,
            out: LinkOut::new(outbound.clone()),
            partial: Arc::default(),
            credits: HashMap::new(),
            task: None,
            incoming: None,
            uncredited: Arc::default(),
            transaction,
            used: false,
        }
    }

    /// As its transaction ends it, while `running` is what it runs.
    fn opened(&self, running: Option<AbortHandle>) -> Box<dyn idle::OpenLink> {
        Box::new(OpenLink { key: self.key, out: self.out.clone(), partial: Arc::clone(&self.partial), running })
    }

    /// Lets go of a statement that is done, so that it is not aborted: it may still have to tell the host so.
    fn release_finished_statement(&mut self) {
        if matches!(self.out.stage(), Stage::Open | Stage::Ended) {
            (self.task, self.incoming) = (None, None);
        }
    }

    fn abort(&self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }

    /// Stops what it runs, but for the end of its transaction: a `COMMIT` that has begun may be saved whatever is done.
    /// Gives the stage it was in.
    pub(super) fn stop(&self) -> Stage {
        let stage = self.out.silence();
        if matches!(stage, Stage::Open | Stage::Running) {
            self.abort();
        }
        stage
    }

    /// The client is done with the link: if its transaction was not, that rolls back.
    pub(super) fn close(&mut self) {
        self.release_finished_statement();
        if matches!(self.stop(), Stage::Open | Stage::Running) {
            self.transaction.roll_back_unless_committing(Ending::rolled_back(Outcome::Cancelled, None));
        }
        self.transaction.links().remove(&self.key);
    }

    /// Ends it, whatever statement it runs, and rolls its transaction back. Not while that ends by itself.
    fn end(&mut self, outcome: Outcome, error: &LinkError) {
        self.release_finished_statement();
        let why = (outcome == Outcome::Error).then(|| error.message.clone());
        let roll_back = || self.transaction.roll_back_unless_committing(Ending::rolled_back(outcome, why));
        if !self.out.end_unless_ending(link_end(self.key.0, self.key.1, Some(error)), roll_back) {
            return;
        }
        self.abort();
        self.partial.lock().expect("partial lock poisoned").clear();
        self.incoming = None;
    }

    fn fail(&mut self, error: &LinkError) {
        self.end(Outcome::Error, error);
    }

    /// `COMMIT`, or `ROLLBACK`.
    fn end_transaction(&mut self, commits: bool, busy: Busy, runtime: &Handle, scope: Scope) {
        self.out.enter(Stage::Ending);
        let transaction = Arc::clone(&self.transaction);
        let (out, (ns, link)) = (self.out.clone(), self.key);
        self.task = Some(runtime.spawn(context::scope(scope, async move {
            let _busy = busy;
            let committing = commits.then(|| transaction.begin_commit());
            let done = if commits { commit(&transaction).await } else { Ok(()) };
            if !commits || done.is_err() {
                transaction.open.roll_back();
            }
            transaction.log.end(match &done {
                Ok(()) if commits => Ending::committed(),
                Ok(()) => Ending::rolled_back(Outcome::Ok, None),
                Err(error) => Ending { verb: "commit", outcome: Outcome::Error, error: Some(error.message.clone()) },
            });
            drop(committing);
            let reply = match done {
                Ok(()) => CROSSING_DONE.to_owned(),
                Err(error) => control_error(&error),
            };
            for frame in stream_data_frames(ns, link, CONTROL_STREAM, &stream_payload(&reply, &[])) {
                let _ = out.send(frame);
            }
            let _ = out.send(stream_end(ns, link, CONTROL_STREAM));
            out.end(link_end(ns, link, None));
        })));
    }
}

impl Connection {
    pub(super) fn link_frame(&mut self, header: &Header, body: &[u8]) -> Result<(), ProtocolError> {
        let ns = header.int("ns").unwrap_or(0);
        let link = header.int("link").unwrap_or(0);
        if !self.sessions.contains_key(&ns) {
            return Err(ProtocolError::UnknownSession(ns));
        }
        let key = (ns, link);
        if header.frame_type() == FT_LINK_OPEN {
            return self.open_link(key, header.str("txn"));
        }
        let Some(state) = self.links.get_mut(&key) else {
            return Err(ProtocolError::UnknownLink { ns, link });
        };
        state.release_finished_statement();
        let stage = state.out.stage();
        let stream = header.int("stream").unwrap_or(0);
        match header.frame_type() {
            FT_LINK_CLOSE => {
                state.close();
                self.links.remove(&key);
            }
            FT_LINK_CANCEL => state.end(Outcome::Cancelled, &LinkError::interrupted("cancelled")),
            FT_STREAM_CREDIT => {
                if let Some(credits) = state.credits.get(&stream) {
                    top_up(credits, header.int("n").unwrap_or(0));
                }
            }
            FT_STREAM_END => {
                if state.partial.lock().expect("partial lock poisoned").contains_key(&stream) {
                    let refusal = format!("stream {stream} ended within a frame");
                    state.fail(&LinkError::invalid_input(refusal));
                    return Ok(());
                }
                if carries_rows_to_far(stream)
                    && let Some(incoming) = &state.incoming
                {
                    let _ = incoming.send(Incoming::End { stream });
                }
            }
            FT_STREAM_DATA if stage != Stage::Ended => {
                let (payload, held) = match append_piece(&state.partial, &self.memory, stream, body, header) {
                    Ok(Some(whole)) => whole,
                    Ok(None) => return Ok(()),
                    Err(error) => {
                        state.fail(&error);
                        return Ok(());
                    }
                };
                if carries_rows_to_far(stream) {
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
                let done = match stage {
                    Stage::Ending => return Err(ProtocolError::Ending { link }),
                    Stage::Open => self.control(key, &payload),
                    _ => Err(LinkError::invalid_input("control frame while a statement runs")),
                };
                if let (Err(error), Some(state)) = (done, self.links.get_mut(&key)) {
                    state.fail(&error);
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn open_link(&mut self, key: Key, txn: Option<&str>) -> Result<(), ProtocolError> {
        if self.links.contains_key(&key) {
            return Err(ProtocolError::DuplicateLink { ns: key.0, link: key.1 });
        }
        if self.links.len() >= MAX_KNOWN_LINKS {
            return Err(ProtocolError::TooManyLinks);
        }
        self.links.values_mut().for_each(Link::release_finished_statement);
        let open = self.links.values().filter(|link| link.out.stage() != Stage::Ended);
        if open.count() >= MAX_LINKS {
            let mut refused = Link::new(key, &self.outbound, Arc::new(ClientTransaction::new(self.runtime.clone())));
            let refusal = format!("too many links open on this connection (limit {MAX_LINKS})");
            refused.fail(&LinkError::invalid_input(refusal));
            self.links.insert(key, refused);
            return Ok(());
        }
        let transaction = match txn {
            Some(txn) => self.transaction_or_new(txn),
            None => self.new_transaction(),
        };
        let link = Link::new(key, &self.outbound, transaction);
        link.transaction.links().insert(key, link.opened(None));
        self.links.insert(key, link);
        Ok(())
    }

    fn new_transaction(&self) -> Arc<ClientTransaction> {
        let transaction = Arc::new(ClientTransaction::new(self.runtime.clone()));
        self.watched.add(&transaction);
        transaction
    }

    fn transaction_or_new(&mut self, txn: &str) -> Arc<ClientTransaction> {
        self.transactions.retain(|_, transaction| transaction.strong_count() > 0);
        if let Some(transaction) = self.transactions.get(txn).and_then(Weak::upgrade) {
            return transaction;
        }
        let transaction = self.new_transaction();
        self.transactions.insert(txn.to_owned(), Arc::downgrade(&transaction));
        transaction
    }

    /// A control frame on a link that runs nothing. An error ends it.
    fn control(&mut self, key: Key, payload: &[u8]) -> Result<(), LinkError> {
        let (header, _) = split_payload(payload)?;
        let scope = self.scope();
        if header == CROSSING_COMMIT || header == CROSSING_ROLLBACK {
            let state = self.links.get_mut(&key).expect("checked by link_frame");
            let busy = state.transaction.begin_work()?;
            state.end_transaction(header == CROSSING_COMMIT, busy, &self.runtime, scope);
            return Ok(());
        }
        let Some(frame) = parse_plan_frame(header)? else {
            let first = header.lines().next().unwrap_or_default();
            return Err(LinkError::not_implemented(format!("n6k-fusion does not serve {first} yet")));
        };
        self.refresh_sessions().map_err(LinkError::permission)?;
        let (ns, link) = key;
        let session = &self.sessions[&ns];
        if let Some(why) = session.gone.clone() {
            return Err(LinkError::invalid_input(why));
        }
        let catalog = session.name.clone();
        let mut open = vec![(catalog.clone(), Arc::clone(&session.database))];
        let mut gone: Vec<(String, String)> = Vec::new();
        for other in self.sessions.values() {
            if let Some(why) = &other.gone {
                gone.push((other.name.clone(), why.clone()));
            } else if !open.iter().any(|(name, _)| *name == other.name) {
                open.push((other.name.clone(), Arc::clone(&other.database)));
            }
        }
        self.core.serve(open);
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
        let busy = state.transaction.begin_work()?;
        let (incoming, incoming_rx) = unbounded_channel();
        state.incoming = Some(incoming);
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
            core: self.core.clone(),
            gone,
            frame,
            credits,
            incoming: incoming_rx,
            uncredited: Arc::clone(&state.uncredited),
            wrote: AtomicBool::new(false),
            transaction: Arc::clone(&state.transaction),
            _busy: busy,
            clock: Arc::clone(&scope.clock),
            wants: self.wants.clone(),
            facts: Arc::clone(&facts),
            continues: std::mem::replace(&mut state.used, true),
            outbound: state.out.clone(),
        };
        state.out.enter(Stage::Running);
        let task = self.runtime.spawn(context::scope(scope, statement.run(logged)));
        if let Some(open) = state.transaction.links().get_mut(&key) {
            *open = state.opened(Some(task.abort_handle()));
        }
        state.task = Some(task);
        Ok(())
    }
}

/// A frame of `stream`, once `body` is the last of its pieces.
fn append_piece(
    partial: &Partial,
    memory: &Arc<ClientMemory>,
    stream: i64,
    body: &[u8],
    header: &Header,
) -> Result<Option<(Vec<u8>, Reservation)>, LinkError> {
    let most = if carries_rows_to_far(stream) { memory.client_limit() / 2 } else { MAX_CONTROL_BYTES };
    let mut more = body.len();
    let mut partials = partial.lock().expect("partial lock poisoned");
    let (pieces, held) = partials.entry(stream).or_insert_with(|| {
        more += PARTIAL_BYTES;
        (Vec::new(), Reservation::new(Arc::clone(memory)))
    });
    if pieces.len() + body.len() > most {
        let refusal = format!("a frame is larger than {} MB: send fewer rows at a time", most >> 20);
        return Err(LinkError::invalid_input(refusal));
    }
    held.try_grow(more)?;
    pieces.extend_from_slice(body);
    Ok(if header.bool("fin") == Some(true) { partials.remove(&stream) } else { None })
}
