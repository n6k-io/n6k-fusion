//! Hears from a remote that what it serves has changed.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use log::{debug, warn};
use n6k_fusion_crossing::frame::{OP_CATALOG_INVALIDATED, OP_CATALOGS_CHANGED};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::{Mutex as AsyncMutex, oneshot};

use crate::client::{LOG, Remote, RemoteError, Socket, outcome};

const FIRST_WAIT: Duration = Duration::from_secs(1);
const LONGEST_WAIT: Duration = Duration::from_secs(30);

type Asked = (String, oneshot::Sender<Result<(), RemoteError>>);

pub struct Listener {
    remote: u64,
    /// Catalogs to listen for; gone once it is closed.
    ask: Mutex<Option<UnboundedSender<Asked>>>,
    changes: AsyncMutex<UnboundedReceiver<String>>,
}

impl Listener {
    /// Runs on the current runtime.
    pub fn new(remote: &Arc<Remote>) -> Self {
        let (ask, asked) = unbounded_channel();
        let (changed, changes) = unbounded_channel();
        tokio::spawn(listen(Arc::clone(remote), asked, changed));
        Self { remote: remote.id(), ask: Mutex::new(Some(ask)), changes: AsyncMutex::new(changes) }
    }

    /// Once this answers, no change of `catalog` goes unheard.
    pub async fn add(&self, catalog: &str) -> Result<(), RemoteError> {
        let (answer, answered) = oneshot::channel();
        let closed = || RemoteError::Lost("it is closed".to_owned());
        let ask = self.ask.lock().expect("ask lock poisoned").clone().ok_or_else(closed)?;
        ask.send((catalog.to_owned(), answer)).map_err(|_| closed())?;
        drop(ask);
        answered.await.map_err(|_| closed())?
    }

    /// The next catalog that has changed, or may have while the remote was not there; `None` once this is closed.
    pub async fn next(&self) -> Option<String> {
        self.changes.lock().await.recv().await
    }

    pub fn close(&self) {
        let asked = self.ask.lock().expect("ask lock poisoned").take();
        debug!(target: LOG, "remote {}: listener closed (was open: {})", self.remote, asked.is_some());
    }
}

/// The catalogs open on the socket that listens, by `ns`.
type Open = HashMap<i64, String>;

async fn open(socket: &Socket, open: &mut Open, catalog: &str) -> Result<(), RemoteError> {
    let opened = socket.open(catalog).await?;
    open.insert(opened.ns, catalog.to_owned());
    Ok(())
}

/// Whether changes of `catalog`, which the remote may serve, would not be heard on this socket.
fn is_deaf(id: u64, catalog: &str, opened: &Result<(), RemoteError>) -> bool {
    match opened {
        Ok(()) | Err(RemoteError::NotServed(_)) => false,
        Err(error) => {
            warn!(target: LOG, "remote {id}: cannot listen to {catalog:?}, and will try again: {error}");
            true
        }
    }
}

/// Waits, longer each time, or until something is asked. `false` once no one can ask.
async fn paused(wait: &mut Duration, asked: &mut UnboundedReceiver<Asked>, waiting: &mut Vec<Asked>) -> bool {
    tokio::select! {
        () = tokio::time::sleep(*wait) => *wait = (*wait * 2).min(LONGEST_WAIT),
        ask = asked.recv() => match ask {
            Some(ask) => waiting.push(ask),
            None => return false,
        },
    }
    true
}

async fn listen(remote: Arc<Remote>, asked: UnboundedReceiver<Asked>, changed: UnboundedSender<String>) {
    let id = remote.id();
    debug!(target: LOG, "remote {id}: listening");
    listen_until_closed(remote, asked, changed).await;
    debug!(target: LOG, "remote {id}: listening no more");
}

async fn listen_until_closed(
    remote: Arc<Remote>,
    mut asked: UnboundedReceiver<Asked>,
    changed: UnboundedSender<String>,
) {
    let id = remote.id();
    let mut catalogs: BTreeSet<String> = BTreeSet::new();
    let mut waiting: Vec<Asked> = Vec::new();
    let mut wait = FIRST_WAIT;
    loop {
        if catalogs.is_empty() && waiting.is_empty() {
            match asked.recv().await {
                Some(ask) => waiting.push(ask),
                None => return,
            }
        }
        let socket = match remote.connect().await {
            Ok(socket) => socket,
            Err(error) => {
                debug!(target: LOG, "remote {id}: cannot listen to {catalogs:?}, again in {wait:?}: {error}");
                for (_, answer) in waiting.drain(..) {
                    let _ = answer.send(Err(error.clone()));
                }
                if !paused(&mut wait, &mut asked, &mut waiting).await {
                    return;
                }
                continue;
            }
        };
        let mut pushes = socket.subscribe_pushes();
        let mut opened = Open::new();
        // It may have changed while no one listened.
        let mut deaf = false;
        for catalog in &catalogs {
            let done = open(&socket, &mut opened, catalog).await;
            debug!(target: LOG, "remote {id}: {catalog:?} may have changed while unheard; open {}", outcome(&done));
            deaf |= is_deaf(id, catalog, &done);
            let _ = changed.send(catalog.clone());
        }
        if deaf {
            if !paused(&mut wait, &mut asked, &mut waiting).await {
                return;
            }
            continue;
        }
        wait = FIRST_WAIT;
        loop {
            for (catalog, answer) in waiting.drain(..) {
                let done = open(&socket, &mut opened, &catalog).await;
                debug!(target: LOG, "remote {id}: listen for {catalog:?} on socket {}: {}", socket.id(), outcome(&done));
                if done.is_ok() {
                    catalogs.insert(catalog);
                }
                let _ = answer.send(done);
            }
            let push = tokio::select! {
                ask = asked.recv() => match ask {
                    Some(ask) => {
                        waiting.push(ask);
                        continue;
                    }
                    None => return,
                },
                push = pushes.recv() => match push {
                    Some(push) => push.header,
                    None => {
                        debug!(target: LOG, "remote {id}: socket {} lost while listening", socket.id());
                        break;
                    }
                },
            };
            match push.int("op") {
                Some(OP_CATALOG_INVALIDATED) => {
                    let catalog = opened.get(&push.int("ns").unwrap_or(0));
                    debug!(target: LOG, "remote {id}: told that {catalog:?} changed");
                    if let Some(catalog) = catalog {
                        let _ = changed.send(catalog.clone());
                    }
                }
                Some(OP_CATALOGS_CHANGED) => {
                    let listed = push.strings("catalogs");
                    debug!(target: LOG, "remote {id}: told that it serves {listed:?}");
                    for catalog in &catalogs {
                        let (there, was) = (listed.contains(catalog), opened.values().any(|c| c == catalog));
                        if there == was {
                            continue;
                        }
                        opened.retain(|_, c| c != catalog);
                        if there {
                            let done = open(&socket, &mut opened, catalog).await;
                            deaf |= is_deaf(id, catalog, &done);
                        }
                        let _ = changed.send(catalog.clone());
                    }
                    if deaf {
                        break;
                    }
                }
                _ => {}
            }
        }
    }
}
