//! What is served: all of it opened before the server listens, and kept as its source is now.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use futures::future::join_all;
use n6k_fusion_core::context::Context;
use n6k_fusion_core::database::{Database, Problems};
use n6k_fusion_core::grants::{Given, Governed, GrantSpec};
use n6k_fusion_core::outage::Outage;
use n6k_fusion_crossing::error::log_panic;
use n6k_fusion_crossing::served::Served;
use n6k_fusion_provider_duckdb::{DuckDb, DuckDbDatabase};
use n6k_fusion_provider_files::FilesDatabase;
use n6k_fusion_provider_n6k::{Listener, N6kDatabase, Remote, WebSocket};
use n6k_fusion_provider_postgres::{CHANNEL, Changes, PostgresDatabase, TRIGGER, WatchError};
use tokio::sync::Mutex;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use tracing::{debug, error, info, warn};

use crate::config::connections::{Connected, Connection, Refresh};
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
    /// `listener` is `None` while it is started again.
    N6k {
        remote: Arc<Remote>,
        catalog: String,
        listener: Option<Arc<Listener>>,
    },
}

impl Source {
    /// Waits until it may have changed. An error says why a change would now go unheard; the next call waits until it
    /// would be heard again.
    async fn changed(&mut self, name: &str) -> Result<(), String> {
        match self {
            Self::Still => std::future::pending().await,
            Self::Polled(every) => {
                sleep(*every).await;
                Ok(())
            }
            Self::Postgres(changes) => changes.next().await.map_err(|why| cannot_watch(name, &why)),
            Self::N6k { remote, catalog, listener } => {
                if let Some(heard) = listener {
                    if heard.next().await.is_some() {
                        return Ok(());
                    }
                    *listener = None;
                    return Err("what listens for its schema changes has stopped, and is started again".to_owned());
                }
                let mut wait = FIRST_WAIT;
                loop {
                    let again = Arc::new(Listener::new(remote));
                    match again.add(catalog).await {
                        Ok(()) => {
                            *listener = Some(again);
                            return Ok(());
                        }
                        Err(why) => debug!("{name}: what listens for its schema changes cannot start again: {why}"),
                    }
                    sleep(wait).await;
                    wait = (wait * 2).min(LONGEST_WAIT);
                }
            }
        }
    }
}

fn cannot_watch(name: &str, why: &WatchError) -> String {
    let poll = format!("with schema_refresh: 30s beside the postgres of {name} in connections.yml\n");
    match why {
        WatchError::NoTrigger => {
            let trigger = TRIGGER.replace('\n', "\n  ");
            format!(
                "no event trigger notifies {CHANNEL:?}, so schema changes would be missed.\n\n\
                 Run this in the database as an admin:\n\n  {trigger}\n\nOr poll instead, {poll}"
            )
        }
        WatchError::Disabled(trigger) => {
            let trigger = trigger.replace('"', "\"\"");
            format!(
                "{why}, so schema changes would be missed.\n\n\
                 Run this in the database as an admin:\n\n  ALTER EVENT TRIGGER \"{trigger}\" ENABLE;\n\n\
                 Or poll instead, {poll}"
            )
        }
        WatchError::NotHeard(_) => format!("{why}.\n\nPoll for schema changes instead, {poll}"),
        WatchError::Lost(_) => why.to_string(),
    }
}

fn unreadable(name: &str) -> String {
    format!(
        "{name} is not available: its schema cannot be read from the source database. It is retried, and {name} is \
         available again once it can be read."
    )
}

fn unheard(name: &str) -> String {
    format!(
        "{name} is not available: schema changes in its source database can no longer be detected, so what is served \
         may be out of date."
    )
}

/// What it has to be reached at, if anything, tells whether it can be.
type Reached = Option<Arc<Outage>>;

/// What catalogs of one source share.
#[derive(Clone)]
enum Shared {
    Remote(Arc<Remote>),
    DuckDb(Arc<DuckDb>),
}

async fn open(name: &str, connection: &Connection, shared: Option<Shared>) -> Result<(Base, Source, Reached), String> {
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
            Connection::Files { tables, settings } => {
                let database = FilesDatabase::open(settings.clone(), tables.clone()).await?;
                Ok((Base::Other(Arc::new(database)), Source::Still, None))
            }
            Connection::N6k { url, token, catalog } => {
                let remote = match shared {
                    Some(Shared::Remote(remote)) => remote,
                    _ => Remote::new(WebSocket::new(url)?, token),
                };
                let listener = Listener::new(&remote);
                listener.add(catalog).await.map_err(|e| e.to_string())?;
                let database = N6kDatabase::open(&remote, catalog).await.map_err(|e| e.to_string())?;
                let outage = database.outage();
                let source = Source::N6k { remote, catalog: catalog.clone(), listener: Some(Arc::new(listener)) };
                Ok((Base::Other(Arc::new(database)), source, Some(outage)))
            }
            Connection::DuckDb { settings, catalog } => {
                let db = match shared {
                    Some(Shared::DuckDb(db)) => db,
                    _ => open_duckdb(settings.clone()).await?,
                };
                let database = DuckDbDatabase::open(db, catalog.clone()).await?;
                Ok((Base::Other(Arc::new(database)), Source::Still, None))
            }
        }
    };
    timeout(OPENS, opening).await.unwrap_or_else(|_| Err(format!("it did not open within {}s", OPENS.as_secs())))
}

/// Per catalog, what its grants give of what its source has, or why it cannot be opened or governed.
pub type Givens = BTreeMap<String, Result<Vec<Given>, String>>;

pub async fn given(config: &Config) -> Givens {
    let opening = config.iter().map(async |(name, catalog)| {
        let given = match open(name, &catalog.connection, None).await {
            Ok((base, ..)) => Governed::new(base.database(), catalog.grants.clone()).map(|governed| governed.given()),
            Err(why) => Err(why),
        };
        (name.clone(), given)
    });
    join_all(opening).await.into_iter().collect()
}

/// What each catalog's source has, before grants, and what is wrong with each that does not open.
pub async fn described(connections: &BTreeMap<String, Connected>) -> (String, Vec<String>) {
    let opening =
        connections.iter().map(async |(name, connected)| (name, open(name, &connected.connection, None).await));
    let (mut out, mut problems) = (String::new(), Vec::new());
    for (name, opened) in join_all(opening).await {
        match opened {
            Ok((base, ..)) => describe(&mut out, name, &*base.database()),
            Err(why) => problems.push(format!("{name}: {why}")),
        }
    }
    (out, problems)
}

pub fn describe(out: &mut String, name: &str, database: &dyn Database) {
    let _ = writeln!(out, "{name}");
    for table in database.tables() {
        let _ = writeln!(out, "  {}.{}", table.schema, table.name);
        for column in table.columns.iter() {
            let _ = match &column.unsupported {
                Some(why) => writeln!(out, "    {} unsupported: {why}", column.name),
                None if column.nullable => writeln!(out, "    {} {}", column.name, column.data_type),
                None => writeln!(out, "    {} {} NOT NULL", column.name, column.data_type),
            };
        }
        if !table.primary_keys.is_empty() {
            let _ = writeln!(out, "    PRIMARY KEY ({})", table.primary_keys.join(", "));
        }
    }
    for (schema, rpc_name, rpc) in database.rpcs() {
        let params = rpc.params.iter().map(|param| match &param.default {
            Some(default) => format!("{} {} = {default}", param.name, param.type_name),
            None => format!("{} {}", param.name, param.type_name),
        });
        let _ = writeln!(out, "  {schema}.{rpc_name}({})", params.collect::<Vec<_>>().join(", "));
    }
    for unservable in database.unservable() {
        let _ = writeln!(out, "  {}.{} cannot be served: {}", unservable.schema, unservable.name, unservable.why);
    }
}

async fn open_duckdb(settings: n6k_fusion_provider_duckdb::Settings) -> Result<Arc<DuckDb>, String> {
    tokio::task::spawn_blocking(move || DuckDb::open(&settings)).await.map_err(|e| e.to_string())?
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
            .map_err(|e| format!("{}: only clients that sign in by OIDC have values", e.logged))?;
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

async fn open_governed(
    name: &str,
    catalog: &Catalog,
    shared: Option<Shared>,
    knows_clients: bool,
) -> Result<Opened, String> {
    let (base, source, outage) = open(name, &catalog.connection, shared).await?;
    let database = governed(&base, &catalog.grants, knows_clients)?;
    documented(&base, &catalog.docs)?;
    Ok(Opened { base, source, outage, database })
}

/// What a `Config` says to serve, open.
pub struct AllOpened(Vec<(String, Catalog, Opened)>);

/// All of it, or what is wrong with each that does not open.
pub async fn open_all(config: Config, knows_clients: bool) -> Result<AllOpened, Vec<String>> {
    let mut shared = HashMap::new();
    for catalog in config.values() {
        let Some(source) = catalog.source.as_ref().filter(|source| !shared.contains_key(*source)) else {
            continue;
        };
        let opened = match &catalog.connection {
            Connection::N6k { url, token, .. } => {
                WebSocket::new(url).map(|dial| Shared::Remote(Remote::new(dial, token)))
            }
            Connection::DuckDb { settings, .. } => open_duckdb(settings.clone()).await.map(Shared::DuckDb),
            _ => continue,
        };
        shared.insert(source.clone(), opened.map_err(|why| vec![format!("{source}: {why}")])?);
    }
    let opening = config.into_iter().map(async |(name, catalog)| {
        let of = catalog.source.as_ref().and_then(|source| shared.get(source)).cloned();
        let opened = open_governed(&name, &catalog, of, knows_clients).await;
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
    state: Mutex<State>,
    max_downtime: Option<Duration>,
    /// Told why the server cannot go on.
    failures: UnboundedSender<String>,
}

impl One {
    fn publish(&self, state: &mut State, base: Base, database: Arc<dyn Database>) {
        (state.base, state.database) = (base, Arc::clone(&database));
        self.served.replace(&self.name, database).expect("a catalog is served until the server stops");
    }

    /// `failed`: it is not served now, and is served again even if its schema is as it was.
    async fn refresh(&self, failed: bool) -> Result<(), String> {
        let mut state = self.state.lock().await;
        match state.base.refreshed().await? {
            Some((base, mut problems)) => {
                let before = Arc::clone(&state.database);
                let (governed, unfit) =
                    Governed::of_those_that_fit(&base.database(), state.grants.clone(), Some(&*before));
                problems.extend(unfit);
                log_changes(&self.name, &*before, &governed, &problems);
                for wrong in misdocumented(&base, &state.docs) {
                    warn!("{}: {wrong}", self.name);
                }
                self.publish(&mut state, base, Arc::new(governed));
                info!("{}: its schema was read again", self.name);
            }
            None if failed => {
                let (base, database) = (state.base.clone(), Arc::clone(&state.database));
                self.publish(&mut state, base, database);
            }
            None => {}
        }
        if failed {
            info!("{}: served again", self.name);
        }
        Ok(())
    }

    /// Until `refresh` succeeds, clients are told `why` in place of an outage's own error.
    fn fail(&self, outage: &Reached, why: String) -> bool {
        if outage.as_ref().is_some_and(|outage| outage.down().is_some()) {
            return false;
        }
        self.served.fail(&self.name, why).expect("a catalog is served until the server stops");
        true
    }

    /// Waits until it has been down for too long, and says so.
    async fn down_for_too_long(&self, outage: Reached) -> String {
        let Some(outage) = outage else {
            return std::future::pending().await;
        };
        loop {
            sleep(LOOKS).await;
            if let (Some(max), Some(down)) = (self.max_downtime, outage.down())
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
        let mut failed = false;
        loop {
            if let Err(why) = source.changed(&self.name).await {
                if !failed {
                    failed = self.fail(&outage, unheard(&self.name));
                }
                // An outage is logged as such.
                if failed {
                    error!("{}: {why}", self.name)
                } else {
                    debug!("{}: {why}", self.name)
                }
                continue;
            }
            let mut wait = FIRST_WAIT;
            let mut said = String::new();
            loop {
                let Err(why) = self.refresh(failed).await else {
                    failed = false;
                    break;
                };
                if !failed {
                    failed = self.fail(&outage, unreadable(&self.name));
                }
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

/// Its task stops when this is dropped.
struct Running(JoinHandle<()>);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub type AllDocs = Arc<BTreeMap<String, Docs>>;

pub struct Catalogs {
    _running: Vec<Running>,
    docs: AllDocs,
}

fn docs_of<'a>(catalogs: impl Iterator<Item = (&'a String, &'a Catalog)>) -> AllDocs {
    Arc::new(catalogs.map(|(name, catalog)| (name.clone(), catalog.docs.clone())).collect())
}

impl Catalogs {
    /// And what tells why the server cannot go on.
    pub fn start(
        served: Arc<Served>,
        AllOpened(opened): AllOpened,
    ) -> Result<(Arc<Self>, UnboundedReceiver<String>), String> {
        let docs = docs_of(opened.iter().map(|(name, catalog, _)| (name, catalog)));
        let (failures, failed) = unbounded_channel();
        let mut running = Vec::new();
        for (name, catalog, opened) in opened {
            running.push(serve(&served, &failures, &name, catalog, opened)?);
        }
        Ok((Arc::new(Self { _running: running, docs }), failed))
    }

    pub fn docs(&self) -> AllDocs {
        Arc::clone(&self.docs)
    }
}

fn serve(
    served: &Arc<Served>,
    failures: &UnboundedSender<String>,
    name: &str,
    catalog: Catalog,
    opened: Opened,
) -> Result<Running, String> {
    let Opened { base, source, outage, database } = opened;
    let entry = served.add(name, Vec::new()).map_err(|e| e.to_string())?;
    served.finish_opening(name, &entry, Arc::clone(&database));
    let state = State { grants: catalog.grants, docs: catalog.docs, base, database };
    let one = Arc::new(One {
        name: name.to_owned(),
        served: Arc::clone(served),
        state: Mutex::new(state),
        max_downtime: catalog.max_downtime,
        failures: failures.clone(),
    });
    Ok(Running(tokio::spawn(one.run(source, outage))))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use async_trait::async_trait;
    use datafusion::error::DataFusionError;
    use datafusion::logical_expr::LogicalPlan;
    use n6k_fusion_core::database::{Commits, TableInfo};
    use n6k_fusion_core::transaction::Transaction;
    use n6k_fusion_core::write::{Output, Plan};
    use n6k_fusion_crossing::frame::OP_CATALOG_INVALIDATED;
    use n6k_fusion_provider_n6k::{Dial, Wire};
    use n6k_fusion_testing::client::Client;
    use n6k_fusion_testing::memory::Memory;
    use n6k_fusion_testing::plans::all_of;
    use n6k_fusion_testing::{run, serving};

    use super::*;
    use crate::config::perms;

    /// `Memory`, whose schema cannot be read again while `fails`.
    struct Flaky {
        inner: Arc<dyn Database>,
        fails: Arc<AtomicBool>,
    }

    #[async_trait]
    impl Database for Flaky {
        fn tables(&self) -> Vec<TableInfo> {
            self.inner.tables()
        }

        fn can_run(&self, read: &LogicalPlan) -> bool {
            self.inner.can_run(read)
        }

        fn commits(&self) -> Commits {
            self.inner.commits()
        }

        async fn begin(&self, single_read: bool) -> Result<Arc<dyn Transaction>, DataFusionError> {
            self.inner.begin(single_read).await
        }

        async fn execute(&self, transaction: Arc<dyn Transaction>, plan: Plan) -> Result<Output, DataFusionError> {
            self.inner.execute(transaction, plan).await
        }

        async fn reopened(&self) -> Result<Option<(Arc<dyn Database>, Problems)>, String> {
            if self.fails.load(Ordering::SeqCst) {
                Err("permission denied for pg_catalog".to_owned())
            } else {
                Ok(None)
            }
        }
    }

    fn catalog() -> Catalog {
        let perms::Catalog { grants, docs } =
            perms::parse("catalogs: { shop: { tables: { '*': { select: true } } } }").unwrap().remove("shop").unwrap();
        Catalog {
            connection: Connection::Files { tables: Vec::new(), settings: Default::default() },
            max_downtime: None,
            source: None,
            grants,
            docs,
        }
    }

    #[test]
    fn a_disabled_trigger_is_told_to_be_enabled() {
        let said = cannot_watch("shop", &WatchError::Disabled("n6k_ddl".to_owned()));
        assert!(said.contains("ALTER EVENT TRIGGER \"n6k_ddl\" ENABLE;"), "{said}");
        assert!(!said.contains("CREATE"), "{said}");
    }

    #[test]
    fn a_schema_that_cannot_be_read_again_is_not_served_until_it_can() {
        run(async {
            let fails = Arc::new(AtomicBool::new(false));
            let flaky = Flaky { inner: Arc::new(Memory::new(&[])), fails: Arc::clone(&fails) };
            let base = Base::Other(Arc::new(flaky));
            let catalog = catalog();
            let database = governed(&base, &catalog.grants, false).unwrap();
            let opened = Opened { base, source: Source::Polled(Duration::from_millis(10)), outage: None, database };
            let served = serving([]);
            let (failures, _failed) = unbounded_channel();
            let _running = serve(&served, &failures, "shop", catalog, opened).unwrap();
            let mut client = Client::new(&served, &["shop"]).await;
            let items = all_of(&["main", "items"]);
            assert!(client.alone(1, &items).await.is_ok());

            fails.store(true, Ordering::SeqCst);
            assert_eq!(client.recv().await.0.int("op"), Some(OP_CATALOG_INVALIDATED));
            let error = client.alone(1, &items).await.unwrap_err();
            let told = "shop is not available: its schema cannot be read from the source database. It is retried, and \
                        shop is available again once it can be read.";
            assert!(error.contains(told) && !error.contains("pg_catalog"), "{error}");

            fails.store(false, Ordering::SeqCst);
            assert_eq!(client.recv().await.0.int("op"), Some(OP_CATALOG_INVALIDATED));
            assert!(client.alone(1, &items).await.is_ok());
        });
    }

    /// A server in this process, which refuses to be reached while `refuses`.
    struct Here(Arc<Served>, Arc<AtomicBool>);

    #[async_trait]
    impl Dial for Here {
        async fn dial(&self) -> Result<Wire, String> {
            if self.1.load(Ordering::SeqCst) {
                return Err("refused".to_owned());
            }
            let (send, mut inbound) = unbounded_channel::<Vec<u8>>();
            let (replies, receive) = unbounded_channel();
            let (outbound, mut later) = unbounded_channel();
            let mut connection = n6k_fusion_crossing::connection::Connection::new(
                Arc::clone(&self.0),
                Context::default(),
                tokio::runtime::Handle::current(),
                outbound,
            );
            tokio::spawn(async move {
                loop {
                    let frames = tokio::select! {
                        frame = inbound.recv() => match frame.map(|frame| connection.receive(&frame)) {
                            Some(Ok(frames)) => frames,
                            Some(Err(_)) | None => return,
                        },
                        Some(sent) = later.recv() => vec![sent.bytes.clone()],
                    };
                    for frame in frames {
                        let _ = replies.send(Ok(frame));
                    }
                }
            });
            Ok(Wire { send, receive })
        }
    }

    #[test]
    fn what_listens_for_changes_is_started_again() {
        run(async {
            let refuses = Arc::new(AtomicBool::new(false));
            let upstream = serving([("lake", Arc::new(Memory::new(&[])) as Arc<dyn Database>)]);
            let remote = Remote::new(Here(upstream, Arc::clone(&refuses)), "");
            let listener = Arc::new(Listener::new(&remote));
            listener.add("lake").await.unwrap();
            let database = N6kDatabase::open(&remote, "lake").await.unwrap();
            let outage = Some(database.outage());
            let base = Base::Other(Arc::new(database));
            let catalog = catalog();
            let database = governed(&base, &catalog.grants, false).unwrap();
            let source = Source::N6k { remote, catalog: "lake".to_owned(), listener: Some(Arc::clone(&listener)) };
            let opened = Opened { base, source, outage, database };
            let served = serving([]);
            let (failures, _failed) = unbounded_channel();
            let _running = serve(&served, &failures, "shop", catalog, opened).unwrap();
            let mut client = Client::new(&served, &["shop"]).await;
            let items = all_of(&["main", "items"]);
            assert!(client.alone(1, &items).await.is_ok());

            refuses.store(true, Ordering::SeqCst);
            listener.close();
            assert_eq!(client.recv().await.0.int("op"), Some(OP_CATALOG_INVALIDATED));
            let error = client.alone(1, &items).await.unwrap_err();
            let told = "shop is not available: schema changes in its source database can no longer be detected, so \
                        what is served may be out of date.";
            assert!(error.contains(told), "{error}");

            refuses.store(false, Ordering::SeqCst);
            client.with_patience(10);
            assert_eq!(client.recv().await.0.int("op"), Some(OP_CATALOG_INVALIDATED));
            assert!(client.alone(1, &items).await.is_ok());
        });
    }
}
