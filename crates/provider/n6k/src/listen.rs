//! Hears from a remote that what it serves has changed.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use n6k_fusion_crossing::frame::{OP_CATALOG_INVALIDATED, OP_CATALOGS_CHANGED};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::{Mutex as AsyncMutex, oneshot};

use crate::client::{Remote, RemoteError, Socket};

const FIRST_WAIT: Duration = Duration::from_secs(1);
const LONGEST_WAIT: Duration = Duration::from_secs(30);

type Asked = (String, oneshot::Sender<Result<(), RemoteError>>);

pub struct Listener {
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
        Self { ask: Mutex::new(Some(ask)), changes: AsyncMutex::new(changes) }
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
        self.ask.lock().expect("ask lock poisoned").take();
    }
}

/// The catalogs open on the socket that listens, by `ns`.
type Open = HashMap<i64, String>;

async fn open(socket: &Socket, open: &mut Open, catalog: &str) -> Result<(), RemoteError> {
    let opened = socket.open(catalog).await?;
    open.insert(opened.ns, catalog.to_owned());
    Ok(())
}

async fn listen(remote: Arc<Remote>, mut asked: UnboundedReceiver<Asked>, changed: UnboundedSender<String>) {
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
                for (_, answer) in waiting.drain(..) {
                    let _ = answer.send(Err(error.clone()));
                }
                tokio::select! {
                    () = tokio::time::sleep(wait) => wait = (wait * 2).min(LONGEST_WAIT),
                    ask = asked.recv() => match ask {
                        Some(ask) => waiting.push(ask),
                        None => return,
                    },
                }
                continue;
            }
        };
        wait = FIRST_WAIT;
        let mut pushes = socket.pushes();
        let mut opened = Open::new();
        // It may have changed while no one listened.
        for catalog in &catalogs {
            let _ = open(&socket, &mut opened, catalog).await;
            let _ = changed.send(catalog.clone());
        }
        loop {
            for (catalog, answer) in waiting.drain(..) {
                let done = open(&socket, &mut opened, &catalog).await;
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
                    None => break,
                },
            };
            match push.int("op") {
                Some(OP_CATALOG_INVALIDATED) => {
                    if let Some(catalog) = opened.get(&push.int("ns").unwrap_or(0)) {
                        let _ = changed.send(catalog.clone());
                    }
                }
                Some(OP_CATALOGS_CHANGED) => {
                    let listed = push.strings("catalogs");
                    for catalog in &catalogs {
                        let (there, was) = (listed.contains(catalog), opened.values().any(|c| c == catalog));
                        if there == was {
                            continue;
                        }
                        opened.retain(|_, c| c != catalog);
                        if there {
                            let _ = open(&socket, &mut opened, catalog).await;
                        }
                        let _ = changed.send(catalog.clone());
                    }
                }
                _ => {}
            }
        }
    }
}
