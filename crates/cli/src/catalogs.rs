//! What is served: opened after the server listens, tried again until it opens, and kept as its source is now.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use n6k_fusion_core::context::Context;
use n6k_fusion_core::database::{Database, Problems};
use n6k_fusion_core::grants::{Governed, GrantSpec};
use n6k_fusion_crossing::served::{Served, ServedDatabase};
use n6k_fusion_provider_files::FilesDatabase;
use n6k_fusion_provider_n6k::{Listener, N6kDatabase, Remote, WebSocket};
use n6k_fusion_provider_postgres::{CHANNEL, Changes, PostgresDatabase, TRIGGER, WatchError};
use tokio::sync::{Mutex, Notify, OwnedMutexGuard};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use tracing::{debug, error, info, warn};

use crate::config::connections::{Connection, Refresh};
use crate::config::perms::Docs;
use crate::config::{Catalog, Config};

const OPENS: Duration = Duration::from_secs(60);
const FIRST_WAIT: Duration = Duration::from_secs(1);
const LONGEST_WAIT: Duration = Duration::from_secs(30);

/// What the source has, before its grants.
#[derive(Clone)]
enum Base {
    Postgres(Arc<PostgresDatabase>),
    Other(Arc<dyn Database>),
}

impl Base {
    fn database(&self) -> Arc<dyn Database> {
        match self {
            Self::Postgres(database) => Arc::clone(database) as _,
            Self::Other(database) => Arc::clone(database),
        }
    }

    /// `None` if it is as it was.
    async fn refreshed(&self) -> Result<Option<(Self, Problems)>, String> {
        Ok(match self {
            Self::Postgres(database) => {
                database.refreshed().await?.map(|(now, problems)| (Self::Postgres(Arc::new(now)), problems))
            }
            Self::Other(database) => database.reopened().await?.map(|(now, problems)| (Self::Other(now), problems)),
        })
    }
}

enum Source {
    Still,
    Polled(Duration),
    Postgres(Changes),
    N6k(Listener),
}

impl Source {
    /// Waits until it may have changed.
    async fn changed(&mut self, name: &str) {
        match self {
            Self::Still => std::future::pending().await,
            Self::Polled(every) => sleep(*every).await,
            Self::Postgres(changes) => {
                while let Err(why) = changes.next().await {
                    warn!("{name}: {why}");
                }
            }
            Self::N6k(listener) => {
                if listener.next().await.is_none() {
                    std::future::pending().await
                }
            }
        }
    }
}

fn cannot_watch(name: &str, why: &WatchError) -> String {
    let poll = format!("in connections.yml:\n\n  {name}:\n    schema_refresh: 30s\n");
    match why {
        WatchError::NoTrigger => {
            let trigger = TRIGGER.replace('\n', "\n  ");
            format!(
                "no event trigger notifies {CHANNEL:?}, so schema changes would be missed.\n\n\
                 Run this in the database as an admin:\n\n  {trigger}\n\nOr poll instead, {poll}"
            )
        }
        WatchError::NotHeard(_) => format!("{why}.\n\nPoll for schema changes instead, {poll}"),
        WatchError::Lost(_) => why.to_string(),
    }
}

async fn open(name: &str, connection: &Connection) -> Result<(Base, Source), String> {
    let opening = async {
        match connection {
            Connection::Postgres { params, refresh } => {
                let mut database = PostgresDatabase::connect(params.clone(), None).await?;
                let source = match refresh {
                    Refresh::Off => Source::Still,
                    Refresh::Poll(every) => Source::Polled(*every),
                    Refresh::Listen => {
                        let changes = database.changes().await.map_err(|why| cannot_watch(name, &why))?;
                        // It may have changed before anyone listened.
                        if let Some((now, _)) = database.refreshed().await? {
                            database = now;
                        }
                        Source::Postgres(changes)
                    }
                };
                Ok((Base::Postgres(Arc::new(database)), source))
            }
            Connection::Files(files) => {
                let database = FilesDatabase::open(files.clone()).await?;
                Ok((Base::Other(Arc::new(database)), Source::Still))
            }
            Connection::N6k { url, token, catalog } => {
                let remote = Remote::new(WebSocket::new(url)?, token);
                let listener = Listener::new(&remote);
                listener.add(catalog).await.map_err(|e| e.to_string())?;
                let (database, problems) = N6kDatabase::open(&remote, catalog).await.map_err(|e| e.to_string())?;
                not_served(name, &problems);
                Ok((Base::Other(Arc::new(database)), Source::N6k(listener)))
            }
        }
    };
    timeout(OPENS, opening).await.unwrap_or_else(|_| Err(format!("it did not open within {}s", OPENS.as_secs())))
}

fn not_served(name: &str, problems: &Problems) {
    for (of, why) in problems {
        warn!("{name}: not serving {of}: {why}");
    }
}

/// `knows_clients`: whether a client has a context for `$name` in a grant to read.
fn governed(base: &Base, grants: &[GrantSpec], knows_clients: bool) -> Result<Arc<dyn Database>, String> {
    let governed = Governed::new(base.database(), grants.to_vec())?;
    if !knows_clients {
        governed
            .bind(&Context::default())
            .map_err(|e| format!("{e}: only clients that sign in by OIDC have values"))?;
    }
    Ok(Arc::new(governed))
}

struct State {
    grants: Vec<GrantSpec>,
    /// Until it has been opened, or has failed to.
    entry: Option<Arc<ServedDatabase>>,
    base: Option<Base>,
}

struct One {
    name: String,
    served: Arc<Served>,
    knows_clients: bool,
    state: Arc<Mutex<State>>,
    retry: Notify,
}

impl One {
    fn publish(&self, state: &mut State, base: Base, database: Arc<dyn Database>) {
        state.base = Some(base);
        match state.entry.take() {
            Some(entry) => {
                self.served.finish_opening(&self.name, &entry, database);
            }
            None => {
                let _ = self.served.replace(&self.name, database);
            }
        }
    }

    async fn opened(&self, connection: &Connection) -> Result<Source, String> {
        let (base, source) = open(&self.name, connection).await?;
        let mut state = self.state.lock().await;
        let database = governed(&base, &state.grants, self.knows_clients)?;
        self.publish(&mut state, base, database);
        Ok(source)
    }

    async fn opened_at_last(&self, connection: &Connection) -> Source {
        let name = &self.name;
        let mut said = String::new();
        let mut wait = FIRST_WAIT;
        loop {
            match self.opened(connection).await {
                Ok(source) => {
                    info!("{name} is open");
                    return source;
                }
                Err(why) if why == said => debug!("{name} is still not open"),
                Err(why) => {
                    error!("{name} is not open, and will be tried again: {why}");
                    said = why;
                }
            }
            if let Some(entry) = self.state.lock().await.entry.take() {
                self.served.fail_opening(name, &entry, format!("{name} is not available: see the server's log"));
            }
            tokio::select! {
                () = sleep(wait) => wait = (wait * 2).min(LONGEST_WAIT),
                () = self.retry.notified() => wait = FIRST_WAIT,
            }
        }
    }

    async fn refresh(&self) -> Result<(), String> {
        let mut state = self.state.lock().await;
        let Some(base) = &state.base else {
            return Ok(());
        };
        if let Some((base, mut problems)) = base.refreshed().await? {
            let (governed, unfit) = Governed::of_those_that_fit(&base.database(), state.grants.clone());
            problems.extend(unfit);
            not_served(&self.name, &problems);
            self.publish(&mut state, base, Arc::new(governed));
            info!("{}: its schema was read again", self.name);
        }
        Ok(())
    }

    async fn run(self: Arc<Self>, connection: Connection, source: Option<Source>) {
        let mut source = match source {
            Some(source) => source,
            None => self.opened_at_last(&connection).await,
        };
        loop {
            source.changed(&self.name).await;
            let mut wait = FIRST_WAIT;
            while let Err(why) = self.refresh().await {
                warn!("{}: its schema could not be read again: {why}", self.name);
                sleep(wait).await;
                wait = (wait * 2).min(LONGEST_WAIT);
            }
        }
    }
}

struct Running {
    connection: Connection,
    one: Arc<One>,
    task: JoinHandle<()>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Running {
    fn new(one: Arc<One>, connection: Connection, source: Option<Source>) -> Self {
        let task = tokio::spawn(Arc::clone(&one).run(connection.clone(), source));
        Self { connection, one, task }
    }
}

/// A reload that can no longer fail.
enum Change {
    /// It has not been opened yet, by the same connection.
    Grants(OwnedMutexGuard<State>),
    Governed(OwnedMutexGuard<State>, Base, Arc<dyn Database>),
    Connection(Option<OwnedMutexGuard<State>>, Base, Source, Arc<dyn Database>),
}

pub type AllDocs = Arc<BTreeMap<String, Docs>>;

pub struct Catalogs {
    served: Arc<Served>,
    knows_clients: bool,
    running: Mutex<BTreeMap<String, Running>>,
    docs: RwLock<AllDocs>,
}

fn docs_of(config: &Config) -> AllDocs {
    Arc::new(config.iter().map(|(name, catalog)| (name.clone(), catalog.docs.clone())).collect())
}

impl Catalogs {
    /// Returns at once: a client that opens one waits for it.
    pub async fn start(served: Arc<Served>, knows_clients: bool, config: Config) -> Result<Arc<Self>, String> {
        let docs = RwLock::new(docs_of(&config));
        let catalogs = Self { served, knows_clients, running: Mutex::default(), docs };
        let mut running = catalogs.running.lock().await;
        for (name, Catalog { connection, grants, .. }) in config {
            let one = catalogs.listed(&name, grants)?;
            running.insert(name, Running::new(one, connection, None));
        }
        drop(running);
        Ok(Arc::new(catalogs))
    }

    fn listed(&self, name: &str, grants: Vec<GrantSpec>) -> Result<Arc<One>, String> {
        let entry = self.served.add(name, Vec::new()).map_err(|e| e.to_string())?;
        Ok(Arc::new(One {
            name: name.to_owned(),
            served: Arc::clone(&self.served),
            knows_clients: self.knows_clients,
            state: Arc::new(Mutex::new(State { grants, entry: Some(entry), base: None })),
            retry: Notify::new(),
        }))
    }

    pub fn docs(&self) -> AllDocs {
        Arc::clone(&self.docs.read().expect("docs lock poisoned"))
    }

    /// Serves `config` instead, or goes on as before if any of it cannot be.
    pub async fn reload(&self, config: Config) -> Result<(), String> {
        let mut running = self.running.lock().await;
        let docs = docs_of(&config);
        let mut changes = Vec::new();
        for (name, catalog) in config {
            let change = self.change(&name, running.get(&name), &catalog);
            changes.push((change.await.map_err(|why| format!("{name}: {why}"))?, name, catalog));
        }
        let gone: Vec<_> = running.keys().filter(|name| !docs.contains_key(*name)).cloned().collect();
        for name in gone {
            running.remove(&name);
            let _ = self.served.remove(&name);
        }
        for (change, name, Catalog { connection, grants, .. }) in changes {
            match change {
                Change::Grants(mut state) => {
                    state.grants = grants;
                    running[&name].one.retry.notify_one();
                }
                Change::Governed(mut state, base, database) => {
                    state.grants = grants;
                    running[&name].one.publish(&mut state, base, database);
                }
                Change::Connection(state, base, source, database) => {
                    let one = match running.remove(&name) {
                        Some(before) => Arc::clone(&before.one),
                        None => self.listed(&name, Vec::new())?,
                    };
                    let mut state = match state {
                        Some(state) => state,
                        None => Arc::clone(&one.state).lock_owned().await,
                    };
                    state.grants = grants;
                    one.publish(&mut state, base, database);
                    drop(state);
                    running.insert(name, Running::new(one, connection, Some(source)));
                }
            }
        }
        *self.docs.write().expect("docs lock poisoned") = docs;
        Ok(())
    }

    async fn change(&self, name: &str, running: Option<&Running>, catalog: &Catalog) -> Result<Change, String> {
        let Catalog { connection, grants, .. } = catalog;
        match running {
            Some(running) if running.connection == *connection => {
                let state = Arc::clone(&running.one.state).lock_owned().await;
                let Some(base) = state.base.clone() else {
                    return Ok(Change::Grants(state));
                };
                let base = base.refreshed().await?.map_or(base, |(now, _)| now);
                let database = governed(&base, grants, self.knows_clients)?;
                Ok(Change::Governed(state, base, database))
            }
            running => {
                let (base, source) = open(name, connection).await?;
                let database = governed(&base, grants, self.knows_clients)?;
                let state = match running {
                    Some(running) => Some(Arc::clone(&running.one.state).lock_owned().await),
                    None => None,
                };
                Ok(Change::Connection(state, base, source, database))
            }
        }
    }
}

/// Opens each, and says what is wrong with any.
pub async fn check(config: &Config, knows_clients: bool) -> Vec<String> {
    let mut problems = Vec::new();
    for (name, Catalog { connection, grants, .. }) in config {
        let opened = open(name, connection).await;
        let checked = opened.and_then(|(base, _)| governed(&base, grants, knows_clients).map(drop));
        problems.extend(checked.err().map(|why| format!("{name}: {why}")));
    }
    problems
}
