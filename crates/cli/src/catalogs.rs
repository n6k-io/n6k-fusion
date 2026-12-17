//! What is served: all of it opened before the server listens, and kept as its source is now.

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use futures::FutureExt;
use futures::future::join_all;
use n6k_fusion_core::context::Context;
use n6k_fusion_core::database::{Database, Problems};
use n6k_fusion_core::grants::{Governed, GrantSpec};
use n6k_fusion_core::outage::Outage;
use n6k_fusion_crossing::error::log_panic;
use n6k_fusion_crossing::served::Served;
use n6k_fusion_provider_files::FilesDatabase;
use n6k_fusion_provider_n6k::{Listener, N6kDatabase, Remote, WebSocket};
use n6k_fusion_provider_postgres::{CHANNEL, Changes, PostgresDatabase, TRIGGER, WatchError};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::{Mutex, OwnedMutexGuard};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use tracing::{debug, error, info, warn};

use crate::config::connections::{Connection, Refresh};
use crate::config::perms::{Docs, split_name};
use crate::config::{Catalog, Config};

const OPENS: Duration = Duration::from_secs(60);
const FIRST_WAIT: Duration = Duration::from_secs(1);
const LONGEST_WAIT: Duration = Duration::from_secs(30);
/// How often an outage is looked at.
const LOOKS: Duration = Duration::from_millis(500);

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

/// What it has to be reached at, if anything, tells whether it can be.
type Reached = Option<Arc<Outage>>;

async fn open(name: &str, connection: &Connection) -> Result<(Base, Source, Reached), String> {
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
                let outage = database.outage();
                Ok((Base::Postgres(Arc::new(database)), source, Some(outage)))
            }
            Connection::Files(files) => {
                let database = FilesDatabase::open(files.clone()).await?;
                Ok((Base::Other(Arc::new(database)), Source::Still, None))
            }
            Connection::N6k { url, token, catalog } => {
                let remote = Remote::new(WebSocket::new(url)?, token);
                let listener = Listener::new(&remote);
                listener.add(catalog).await.map_err(|e| e.to_string())?;
                let database = N6kDatabase::open(&remote, catalog).await.map_err(|e| e.to_string())?;
                let outage = database.outage();
                Ok((Base::Other(Arc::new(database)), Source::N6k(listener), Some(outage)))
            }
        }
    };
    timeout(OPENS, opening).await.unwrap_or_else(|_| Err(format!("it did not open within {}s", OPENS.as_secs())))
}

/// Of what `name` served `before`, and what it does `now`.
fn log_changes(name: &str, before: &dyn Database, now: &dyn Database, problems: &Problems) {
    let of = |schema: &str, table: &str| format!("{schema}.{table}");
    let broken: Vec<String> = now.unservable().iter().map(|b| of(&b.schema, &b.name)).collect();
    for (of, why) in problems {
        match broken.contains(of) {
            true => error!("{name}: {of} cannot be served: {why}"),
            false => warn!("{name}: not serving {of}: {why}"),
        }
    }
    for table in before.tables().iter().filter(|t| now.table(&t.schema, &t.name).is_none()) {
        let of = of(&table.schema, &table.name);
        if !problems.iter().any(|(named, _)| *named == of) {
            warn!("{name}: not serving {of}: it is gone");
        }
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
    if governed.tables().is_empty() && governed.rpcs().is_empty() {
        return Err("nothing of it is granted, or there is nothing in it".to_owned());
    }
    Ok(Arc::new(governed))
}

/// The columns that `docs` has and its tables do not. A table that is not there is for its grant to tell of.
fn misdocumented(base: &Base, docs: &Docs) -> Vec<String> {
    let database = base.database();
    let mut wrong = Vec::new();
    for (of, docs) in docs.tables.iter().filter(|(_, docs)| !docs.columns.is_empty()) {
        let table = split_name(of).ok().and_then(|(schema, table)| database.table(&schema, &table));
        let Some(table) = table else {
            continue;
        };
        let unknown = docs.columns.keys().filter(|column| table.columns.get(column).is_none());
        wrong.extend(unknown.map(|column| format!("{of} has no column {column:?} to document")));
    }
    wrong
}

fn documented(base: &Base, docs: &Docs) -> Result<(), String> {
    let wrong = misdocumented(base, docs);
    if wrong.is_empty() { Ok(()) } else { Err(wrong.join("; ")) }
}

struct Opened {
    base: Base,
    source: Source,
    outage: Reached,
    database: Arc<dyn Database>,
}

async fn open_governed(name: &str, catalog: &Catalog, knows_clients: bool) -> Result<Opened, String> {
    let (base, source, outage) = open(name, &catalog.connection).await?;
    let database = governed(&base, &catalog.grants, knows_clients)?;
    documented(&base, &catalog.docs)?;
    Ok(Opened { base, source, outage, database })
}

/// What a `Config` says to serve, open.
pub struct AllOpened(Vec<(String, Catalog, Opened)>);

/// All of it, or what is wrong with each that does not open.
pub async fn open_all(config: Config, knows_clients: bool) -> Result<AllOpened, Vec<String>> {
    let opening = config.into_iter().map(async |(name, catalog)| {
        let opened = open_governed(&name, &catalog, knows_clients).await;
        (name, catalog, opened)
    });
    let (mut all, mut problems) = (Vec::new(), Vec::new());
    for (name, catalog, opened) in join_all(opening).await {
        match opened {
            Ok(opened) => all.push((name, catalog, opened)),
            Err(why) => problems.push(format!("{name}: {why}")),
        }
    }
    if problems.is_empty() { Ok(AllOpened(all)) } else { Err(problems) }
}

struct State {
    grants: Vec<GrantSpec>,
    docs: Docs,
    base: Base,
    /// `base`, under its grants.
    database: Arc<dyn Database>,
}

struct One {
    name: String,
    served: Arc<Served>,
    state: Arc<Mutex<State>>,
    max_downtime: RwLock<Option<Duration>>,
    /// Told why the server cannot go on.
    failures: UnboundedSender<String>,
}

impl One {
    fn publish(&self, state: &mut State, base: Base, database: Arc<dyn Database>) {
        (state.base, state.database) = (base, Arc::clone(&database));
        // It is not there once a reload has removed it, and this is then about to be stopped.
        let _ = self.served.replace(&self.name, database);
    }

    async fn refresh(&self) -> Result<(), String> {
        let mut state = self.state.lock().await;
        if let Some((base, mut problems)) = state.base.refreshed().await? {
            let before = Arc::clone(&state.database);
            let (governed, unfit) = Governed::of_those_that_fit(&base.database(), state.grants.clone(), Some(&*before));
            problems.extend(unfit);
            log_changes(&self.name, &*before, &governed, &problems);
            for wrong in misdocumented(&base, &state.docs) {
                warn!("{}: {wrong}", self.name);
            }
            self.publish(&mut state, base, Arc::new(governed));
            info!("{}: its schema was read again", self.name);
        }
        Ok(())
    }

    fn set_max_downtime(&self, max: Option<Duration>) {
        *self.max_downtime.write().expect("max_downtime lock poisoned") = max;
    }

    /// Waits until it has been down for too long, and says so.
    async fn down_for_too_long(&self, outage: Reached) -> String {
        let Some(outage) = outage else {
            return std::future::pending().await;
        };
        loop {
            sleep(LOOKS).await;
            let max = *self.max_downtime.read().expect("max_downtime lock poisoned");
            if let (Some(max), Some(down)) = (max, outage.down())
                && down.since.elapsed() > max
            {
                let max = humantime::format_duration(max);
                return format!("{} has been down for longer than its max_downtime of {max}: {}", self.name, down.why);
            }
        }
    }

    async fn run(self: Arc<Self>, source: Source, outage: Reached) {
        let follows = async {
            tokio::select! {
                () = self.follow(source, outage.clone()) => {}
                why = self.down_for_too_long(outage.clone()) => drop(self.failures.send(why)),
            }
        };
        if let Err(panic) = AssertUnwindSafe(follows).catch_unwind().await {
            log_panic(&self.name, &*panic);
            let _ = self.failures.send(format!("{}: what keeps it up to date has failed", self.name));
        }
    }

    async fn follow(&self, mut source: Source, outage: Reached) {
        loop {
            source.changed(&self.name).await;
            let mut wait = FIRST_WAIT;
            let mut said = String::new();
            while let Err(why) = self.refresh().await {
                // An outage is logged as such.
                if why == said || outage.as_ref().is_some_and(|outage| outage.down().is_some()) {
                    debug!("{}: its schema could still not be read again: {why}", self.name);
                } else {
                    error!("{}: its schema could not be read again, and will be: {why}", self.name);
                    said = why;
                }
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
    fn new(one: Arc<One>, connection: Connection, source: Source, outage: Reached) -> Self {
        let task = tokio::spawn(Arc::clone(&one).run(source, outage));
        Self { connection, one, task }
    }
}

/// A reload that can no longer fail.
enum Change {
    Governed(OwnedMutexGuard<State>, Base, Arc<dyn Database>),
    Connection(Option<OwnedMutexGuard<State>>, Opened),
}

pub type AllDocs = Arc<BTreeMap<String, Docs>>;

pub struct Catalogs {
    served: Arc<Served>,
    knows_clients: bool,
    running: Mutex<BTreeMap<String, Running>>,
    docs: RwLock<AllDocs>,
    failures: UnboundedSender<String>,
}

fn docs_of<'a>(catalogs: impl Iterator<Item = (&'a String, &'a Catalog)>) -> AllDocs {
    Arc::new(catalogs.map(|(name, catalog)| (name.clone(), catalog.docs.clone())).collect())
}

impl Catalogs {
    /// And what tells why the server cannot go on.
    pub async fn start(
        served: Arc<Served>,
        knows_clients: bool,
        AllOpened(opened): AllOpened,
    ) -> Result<(Arc<Self>, UnboundedReceiver<String>), String> {
        let docs = RwLock::new(docs_of(opened.iter().map(|(name, catalog, _)| (name, catalog))));
        let (failures, failed) = unbounded_channel();
        let catalogs = Self { served, knows_clients, running: Mutex::default(), docs, failures };
        let mut running = catalogs.running.lock().await;
        for (name, catalog, opened) in opened {
            let one = catalogs.serve(&name, catalog, opened)?;
            running.insert(name, one);
        }
        drop(running);
        Ok((Arc::new(catalogs), failed))
    }

    fn serve(&self, name: &str, catalog: Catalog, opened: Opened) -> Result<Running, String> {
        let Opened { base, source, outage, database } = opened;
        let entry = self.served.add(name, Vec::new()).map_err(|e| e.to_string())?;
        self.served.finish_opening(name, &entry, Arc::clone(&database));
        let state = State { grants: catalog.grants, docs: catalog.docs, base, database };
        let one = Arc::new(One {
            name: name.to_owned(),
            served: Arc::clone(&self.served),
            state: Arc::new(Mutex::new(state)),
            max_downtime: RwLock::new(catalog.max_downtime),
            failures: self.failures.clone(),
        });
        Ok(Running::new(one, catalog.connection, source, outage))
    }

    pub fn docs(&self) -> AllDocs {
        Arc::clone(&self.docs.read().expect("docs lock poisoned"))
    }

    /// Serves `config` instead, or goes on as before if any of it cannot be.
    pub async fn reload(&self, config: Config) -> Result<(), String> {
        let mut running = self.running.lock().await;
        let docs = docs_of(config.iter());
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
        for (change, name, catalog) in changes {
            match change {
                Change::Governed(mut state, base, database) => {
                    (state.grants, state.docs) = (catalog.grants, catalog.docs);
                    running[&name].one.set_max_downtime(catalog.max_downtime);
                    running[&name].one.publish(&mut state, base, database);
                }
                Change::Connection(state, opened) => {
                    let now = match (running.remove(&name), state) {
                        (Some(before), Some(mut state)) => {
                            let one = Arc::clone(&before.one);
                            (state.grants, state.docs) = (catalog.grants, catalog.docs);
                            one.set_max_downtime(catalog.max_downtime);
                            one.publish(&mut state, opened.base, opened.database);
                            drop(state);
                            Running::new(one, catalog.connection, opened.source, opened.outage)
                        }
                        _ => self.serve(&name, catalog, opened)?,
                    };
                    running.insert(name, now);
                }
            }
        }
        *self.docs.write().expect("docs lock poisoned") = docs;
        Ok(())
    }

    async fn change(&self, name: &str, running: Option<&Running>, catalog: &Catalog) -> Result<Change, String> {
        let Catalog { connection, grants, docs, .. } = catalog;
        match running {
            Some(running) if running.connection == *connection => {
                let state = Arc::clone(&running.one.state).lock_owned().await;
                let base = match state.base.refreshed().await? {
                    None => state.base.clone(),
                    Some((now, problems)) => {
                        if !problems.is_empty() {
                            let problems: Vec<_> = problems.iter().map(|(of, why)| format!("{of}: {why}")).collect();
                            return Err(problems.join("; "));
                        }
                        now
                    }
                };
                let database = governed(&base, grants, self.knows_clients)?;
                documented(&base, docs)?;
                Ok(Change::Governed(state, base, database))
            }
            running => {
                let opened = open_governed(name, catalog, self.knows_clients).await?;
                let state = match running {
                    Some(running) => Some(Arc::clone(&running.one.state).lock_owned().await),
                    None => None,
                };
                Ok(Change::Connection(state, opened))
            }
        }
    }
}
