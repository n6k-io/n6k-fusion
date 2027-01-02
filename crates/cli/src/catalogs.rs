//! What is served: all of it opened before the server listens, and kept as its source is now.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use futures::future::join_all;
use n6k_fusion_common::grants::{Given, Grants, VERBS};
use n6k_fusion_common::types::Columns;
use n6k_fusion_protocol::provider::{Context, GrantSpec, Problems, Provider, Table};
use n6k_fusion_serving::error::log_panic;
use n6k_fusion_serving::limited::Limited;
use n6k_fusion_serving::served::Served;
use tokio::sync::Mutex;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use tracing::{debug, error, info, warn};

use crate::config::connections::Connected;
use crate::config::perms::{Docs, split_name};
use crate::config::{Catalog, Config};
use crate::kinds::{self, Connection, Reached, Shared, Watch};

const FIRST_WAIT: Duration = Duration::from_secs(1);
const LONGEST_WAIT: Duration = Duration::from_secs(30);
/// How often an outage is looked at.
const LOOKS: Duration = Duration::from_millis(500);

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

async fn open(name: &str, connection: &dyn Connection, shared: Option<Shared>) -> Result<kinds::Opened, String> {
    let opening = connection.open(name, shared);
    let opens = connection.opens();
    timeout(opens, opening).await.unwrap_or_else(|_| Err(format!("it did not open within {}s", opens.as_secs())))
}

/// Per catalog, what its grants give of what its source has, or why it cannot be opened or governed.
pub type Givens = BTreeMap<String, Result<Vec<Given>, String>>;

pub async fn given(config: &Config) -> Givens {
    let opening = config.iter().map(async |(name, catalog)| {
        let given = match open_to_all(name, &*catalog.connection).await {
            Ok(opened) => {
                let (tables, rpcs) = (opened.database.tables(), opened.database.rpcs());
                match Grants::of_specs(&tables, &rpcs, catalog.grants.clone()) {
                    (_, problems) if !problems.is_empty() => Err(told(&problems)),
                    (grants, _) => Ok(grants.given()),
                }
            }
            Err(why) => Err(why),
        };
        (name.clone(), given)
    });
    join_all(opening).await.into_iter().collect()
}

fn told(problems: &Problems) -> String {
    problems.iter().map(|(name, why)| format!("{name}: {why}")).collect::<Vec<_>>().join("; ")
}

pub fn everything() -> Vec<GrantSpec> {
    VERBS.into_iter().chain(["call"]).map(|verb| GrantSpec::everything(verb, None)).collect()
}

/// With all of it granted: what its source has.
async fn open_to_all(name: &str, connection: &dyn Connection) -> Result<kinds::Opened, String> {
    let opened = open(name, connection, None).await?;
    opened.database.set_grants(everything()).await.map_err(|e| e.to_string())?;
    Ok(opened)
}

/// What each catalog's source has, before grants, and what is wrong with each that does not open.
pub async fn described(connections: &BTreeMap<String, Connected>) -> (String, Vec<String>) {
    each_opened(connections, describe).await
}

/// A perms.yml of every table and RPC that opens, none of them granted.
pub async fn perms_template(connections: &BTreeMap<String, Connected>) -> (String, Vec<String>) {
    let (grants, problems) = each_opened(connections, ungranted).await;
    (format!("catalogs:\n{grants}"), problems)
}

async fn each_opened(
    connections: &BTreeMap<String, Connected>,
    write: fn(&mut String, &str, &dyn Provider),
) -> (String, Vec<String>) {
    let opening =
        connections.iter().map(async |(name, connected)| (name, open_to_all(name, &*connected.connection).await));
    let (mut out, mut problems) = (String::new(), Vec::new());
    for (name, opened) in join_all(opening).await {
        match opened {
            Ok(opened) => write(&mut out, name, &*opened.database),
            Err(why) => problems.push(format!("{name}: {why}")),
        }
    }
    (out, problems)
}

fn ungranted(out: &mut String, name: &str, database: &dyn Provider) {
    let _ = writeln!(out, "  {}:\n    tables:", yaml_key(name));
    let mut any = false;
    for table in database.tables() {
        let columns = Columns::of_table(&table.columns);
        let columns: Vec<String> = columns.iter().map(|c| format!("{} {}", c.name, c.data_type)).collect();
        let _ = writeln!(out, "      # {}", columns.join(", "));
        let _ =
            writeln!(out, "      {}:\n        select: false", yaml_key(&format!("{}.{}", table.schema, table.name)));
        any = true;
    }
    for rpc in database.rpcs() {
        let _ = writeln!(out, "      {}:\n        call: false", yaml_key(&format!("{}.{}", rpc.schema, rpc.name)));
        any = true;
    }
    if !any {
        let _ = writeln!(out, "      \"*\": {{}}");
    }
}

fn yaml_key(key: &str) -> String {
    let plain = key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
        && key.chars().next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
    if plain { key.to_owned() } else { serde_json::to_string(key).unwrap_or_default() }
}

pub fn describe(out: &mut String, name: &str, database: &dyn Provider) {
    let _ = writeln!(out, "{name}");
    for table in database.tables() {
        let _ = writeln!(out, "  {}.{}", table.schema, table.name);
        for column in Columns::of_table(&table.columns).iter() {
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
    for rpc in database.rpcs() {
        let params = rpc.params.iter().map(|param| match &param.default {
            Some(default) => format!("{} {} = {default}", param.name, param.type_name),
            None => format!("{} {}", param.name, param.type_name),
        });
        let _ = writeln!(out, "  {}.{}({})", rpc.schema, rpc.name, params.collect::<Vec<_>>().join(", "));
    }
    for unservable in database.unservable() {
        let _ = writeln!(out, "  {}.{} cannot be served: {}", unservable.schema, unservable.name, unservable.why);
    }
}

/// Of what `name` served `before`, and what it does `now`.
fn log_changes(name: &str, before: &dyn Provider, now: &dyn Provider, problems: &Problems) {
    let of = |schema: &str, table: &str| format!("{schema}.{table}");
    let broken: Vec<String> = now.unservable().iter().map(|b| of(&b.schema, &b.name)).collect();
    for (of, why) in problems {
        match broken.contains(of) {
            true => error!("{name}: {of} cannot be served: {why}"),
            false => warn!("{name}: not serving {of}: {why}"),
        }
    }
    let tables = now.tables();
    for table in before.tables().iter().filter(|t| table_of(&tables, &t.schema, &t.name).is_none()) {
        let of = of(&table.schema, &table.name);
        if !problems.iter().any(|(named, _)| *named == of) {
            warn!("{name}: not serving {of}: it is gone");
        }
    }
}

fn table_of<'a>(tables: &'a [Table], schema: &str, name: &str) -> Option<&'a Table> {
    tables.iter().find(|table| table.schema == schema && table.name == name)
}

/// Gives `provider` its grants. `knows_clients`: whether a client has a context for `$name` in a grant to read.
async fn govern(provider: &Arc<dyn Provider>, grants: &[GrantSpec], knows_clients: bool) -> Result<(), String> {
    let problems = provider.set_grants(grants.to_vec()).await.map_err(|e| e.to_string())?;
    if !problems.is_empty() {
        return Err(told(&problems));
    }
    if !knows_clients {
        provider
            .bind(&Context::default())
            .map_err(|e| format!("{}: only clients that sign in by OIDC have values", e.logged))?;
    }
    if provider.tables().is_empty() && provider.rpcs().is_empty() {
        return Err("nothing of it is granted, or there is nothing in it".to_owned());
    }
    Ok(())
}

/// The columns that `docs` has and its tables do not. A table that is not there is for its grant to tell of.
fn misdocumented(database: &Arc<dyn Provider>, docs: &Docs) -> Vec<String> {
    let mut wrong = Vec::new();
    let tables = database.tables();
    for (of, docs) in docs.tables.iter().filter(|(_, docs)| !docs.columns.is_empty()) {
        let table = split_name(of).ok().and_then(|(schema, table)| table_of(&tables, &schema, &table));
        let Some(table) = table else {
            continue;
        };
        let unknown = docs.columns.keys().filter(|column| table.columns.field_with_name(column).is_err());
        wrong.extend(unknown.map(|column| format!("{of} has no column {column:?} to document")));
    }
    wrong
}

fn documented(base: &Arc<dyn Provider>, docs: &Docs) -> Result<(), String> {
    let wrong = misdocumented(base, docs);
    if wrong.is_empty() { Ok(()) } else { Err(wrong.join("; ")) }
}

struct Opened {
    /// With its grants.
    database: Arc<dyn Provider>,
    watch: Box<dyn Watch>,
    outage: Reached,
}

async fn open_governed(
    name: &str,
    catalog: &Catalog,
    shared: Option<Shared>,
    knows_clients: bool,
) -> Result<Opened, String> {
    let kinds::Opened { database: of, watch, outage } = open(name, &*catalog.connection, shared).await?;
    let database = match &catalog.limits {
        Some(limits) => Arc::new(Limited { of, limits: Arc::clone(limits) }),
        None => of,
    };
    govern(&database, &catalog.grants, knows_clients).await?;
    documented(&database, &catalog.docs)?;
    Ok(Opened { database, watch, outage })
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
        let made = catalog.connection.share().await.map_err(|why| vec![format!("{source}: {why}")])?;
        if let Some(made) = made {
            shared.insert(source.clone(), made);
        }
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
    docs: Docs,
    database: Arc<dyn Provider>,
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
    fn publish(&self, state: &mut State, database: Arc<dyn Provider>) {
        state.database = Arc::clone(&database);
        self.served.replace(&self.name, database).expect("a catalog is served until the server stops");
    }

    /// `failed`: it is not served now, and is served again even if its schema is as it was.
    async fn refresh(&self, failed: bool) -> Result<(), String> {
        let mut state = self.state.lock().await;
        match state.database.reopened().await.map_err(|e| e.to_string())? {
            Some((now, problems)) => {
                log_changes(&self.name, &*state.database, &*now, &problems);
                for wrong in misdocumented(&now, &state.docs) {
                    warn!("{}: {wrong}", self.name);
                }
                self.publish(&mut state, now);
                info!("{}: its schema was read again", self.name);
            }
            None if failed => {
                let database = Arc::clone(&state.database);
                self.publish(&mut state, database);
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

    async fn run(self: Arc<Self>, watch: Box<dyn Watch>, outage: Reached) {
        let follows = async {
            tokio::select! {
                () = self.follow(watch, outage.clone()) => {}
                why = self.down_for_too_long(outage.clone()) => drop(self.failures.send(why)),
            }
        };
        if let Err(panic) = AssertUnwindSafe(follows).catch_unwind().await {
            log_panic(&self.name, &*panic);
            let _ = self.failures.send(format!("{}: what keeps it up to date has failed", self.name));
        }
    }

    async fn follow(&self, mut watch: Box<dyn Watch>, outage: Reached) {
        let mut failed = false;
        loop {
            if let Err(why) = watch.changed(&self.name).await {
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
    let Opened { database, watch, outage } = opened;
    let entry = served.add(name, Vec::new()).map_err(|e| e.to_string())?;
    served.finish_opening(name, &entry, Arc::clone(&database));
    let state = State { docs: catalog.docs, database };
    let one = Arc::new(One {
        name: name.to_owned(),
        served: Arc::clone(served),
        state: Mutex::new(state),
        max_downtime: catalog.max_downtime,
        failures: failures.clone(),
    });
    Ok(Running(tokio::spawn(one.run(watch, outage))))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use async_trait::async_trait;
    use n6k_fusion_crossing::frame::OP_CATALOG_INVALIDATED;
    use n6k_fusion_protocol::provider::{
        Commits, Error, RpcSignature, Supported, Supports, Transaction, Unbound, Unservable,
    };
    use n6k_fusion_provider_n6k::{Dial, Listener, N6kProvider, Remote, Wire};
    use n6k_fusion_scan::Scanned;
    use n6k_fusion_testing::client::Client;
    use n6k_fusion_testing::memory::{Memory, holding};
    use n6k_fusion_testing::plans::all_of;
    use n6k_fusion_testing::{run, serving};

    use super::*;
    use crate::config::perms;
    use crate::kinds::Polled;
    use crate::kinds::files::Files;
    use crate::kinds::n6k::N6kWatch;

    /// A provider whose schema cannot be read again while `fails`.
    struct Flaky {
        inner: Arc<dyn Provider>,
        fails: Arc<AtomicBool>,
    }

    #[async_trait]
    impl Provider for Flaky {
        fn tables(&self) -> Vec<Table> {
            self.inner.tables()
        }

        fn unservable(&self) -> Vec<Unservable> {
            self.inner.unservable()
        }

        async fn set_grants(&self, grants: Vec<GrantSpec>) -> Result<Problems, Error> {
            self.inner.set_grants(grants).await
        }

        fn rpcs(&self) -> Vec<RpcSignature> {
            self.inner.rpcs()
        }

        async fn supports(&self, asked: &Supports) -> Supported {
            self.inner.supports(asked).await
        }

        fn commits(&self) -> Commits {
            self.inner.commits()
        }

        fn limits(&self) -> Vec<Arc<n6k_fusion_protocol::limits::DatabaseLimits>> {
            Vec::new()
        }

        fn bind(&self, context: &Context) -> Result<Option<Arc<dyn Provider>>, Unbound> {
            self.inner.bind(context)
        }

        async fn reopened(&self) -> Result<Option<(Arc<dyn Provider>, Problems)>, Error> {
            if self.fails.load(Ordering::SeqCst) {
                Err(Error::invalid("permission denied for pg_catalog"))
            } else {
                Ok(None)
            }
        }

        async fn begin(&self, single_read: bool) -> Result<Box<dyn Transaction>, Error> {
            self.inner.begin(single_read).await
        }
    }

    fn catalog() -> Catalog {
        let perms::Catalog { grants, docs } =
            perms::parse("catalogs: { shop: { tables: { '*': { select: true } } } }").unwrap().remove("shop").unwrap();
        Catalog {
            connection: Arc::new(Files { tables: Vec::new(), settings: Default::default() }),
            limits: None,
            max_downtime: None,
            source: None,
            grants,
            docs,
        }
    }

    #[test]
    fn a_schema_that_cannot_be_read_again_is_not_served_until_it_can() {
        run(async {
            let fails = Arc::new(AtomicBool::new(false));
            let inner = Arc::new(Scanned::new(Arc::new(Memory::new(&[]))));
            let database: Arc<dyn Provider> = Arc::new(Flaky { inner, fails: Arc::clone(&fails) });
            let catalog = catalog();
            govern(&database, &catalog.grants, false).await.unwrap();
            let watch = Box::new(Polled(Duration::from_millis(10)));
            let opened = Opened { database, watch, outage: None };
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
                Arc::default(),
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
            let upstream = serving([("lake", holding(&[]))]);
            let remote = Remote::new(Here(upstream, Arc::clone(&refuses)), "");
            let listener = Arc::new(Listener::new(&remote));
            listener.add("lake").await.unwrap();
            let database = N6kProvider::open(&remote, "lake").await.unwrap();
            let outage = Some(database.outage());
            let database: Arc<dyn Provider> = Arc::new(database);
            let catalog = catalog();
            govern(&database, &catalog.grants, false).await.unwrap();
            let watch =
                Box::new(N6kWatch { remote, catalog: "lake".to_owned(), listener: Some(Arc::clone(&listener)) });
            let opened = Opened { database, watch, outage };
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
            assert_eq!(client.recv().await.0.int("op"), Some(OP_CATALOG_INVALIDATED));
            assert!(client.alone(1, &items).await.is_ok());
        });
    }
}
