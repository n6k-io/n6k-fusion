//! What a server serves, and to whom.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::Duration;

use tokio::sync::watch;

use crate::connection::warn_aside;
use crate::event::Events;
use crate::frame::{FT_PUSH, OP_CATALOG_INVALIDATED, OP_CATALOGS_CHANGED, encode, strings};
use crate::stream::Outbound;
use n6k_fusion_common::context::{Context, Include};
use n6k_fusion_common::memory::ServerMemory;
use n6k_fusion_protocol::provider::Provider;

#[derive(Debug, thiserror::Error)]
pub enum ServedError {
    #[error("a database named {0} is already added")]
    AlreadyServed(String),
    #[error("a database needs a name")]
    Unnamed,
    #[error("no database named {0} is served")]
    NotServed(String),
}

/// Of its tables and RPCs, and `main` where it has none.
pub fn schemas_of(provider: &dyn Provider) -> Vec<String> {
    let mut schemas: Vec<String> = provider.tables().into_iter().map(|table| table.schema).collect();
    schemas.extend(provider.rpcs().into_iter().map(|rpc| rpc.schema));
    schemas.sort_unstable();
    schemas.dedup();
    if schemas.is_empty() {
        schemas.push("main".to_owned());
    }
    schemas
}

/// The names of the databases a connection has open, by `ns`.
pub type Attached = Arc<Mutex<BTreeMap<i64, String>>>;

struct Client {
    attached: Weak<Mutex<BTreeMap<i64, String>>>,
    context: Context,
    outbound: Outbound,
    /// Told of every database that is for it, open or not.
    attached_invalidations: bool,
}

/// A provider, by the name it is served as.
pub type Named = (String, Arc<dyn Provider>);

pub enum State {
    Opening,
    Open(Arc<dyn Provider>),
    /// And why.
    Failed(String),
}

/// A database, there for the clients that every `include` allows.
pub struct ServedDatabase {
    pub state: State,
    include: Arc<[Box<dyn Include>]>,
}

impl ServedDatabase {
    fn is_for(&self, context: &Context) -> bool {
        self.include.iter().all(|include| include.allows(context))
    }
}

/// The server's databases by the name a client's `OPEN` names, and its connections.
#[derive(Default)]
pub struct Served {
    /// No other in this process has it.
    pub id: u64,
    pub memory: Arc<ServerMemory>,
    /// How long a transaction may wait for its client.
    pub idle_timeout: Option<Duration>,
    pub events: Events,
    databases: RwLock<BTreeMap<String, Arc<ServedDatabase>>>,
    /// One of them has been opened, has failed, or is gone.
    settled: watch::Sender<()>,
    clients: Mutex<Vec<Client>>,
}

impl Served {
    pub fn within(memory: ServerMemory, idle_timeout: Option<Duration>, events: Events) -> Self {
        static SERVERS: AtomicU64 = AtomicU64::new(1);
        let id = SERVERS.fetch_add(1, Ordering::Relaxed);
        Self { id, memory: Arc::new(memory), idle_timeout, events, ..Self::default() }
    }

    /// Those that are there for a client.
    pub fn names(&self, context: &Context) -> Vec<String> {
        let databases = self.databases.read().expect("databases lock poisoned");
        databases.iter().filter(|(_, entry)| entry.is_for(context)).map(|(name, _)| name.clone()).collect()
    }

    /// `None` if it is not there for this client, as if it were not there at all.
    pub fn get(&self, name: &str, context: &Context) -> Option<Arc<ServedDatabase>> {
        self.entry(name).filter(|entry| entry.is_for(context))
    }

    /// Those there for `context`, bound to it, and those of them that cannot be used, and why.
    pub fn bound(&self, context: &Context) -> (Vec<Named>, Vec<(String, String)>) {
        let (mut open, mut gone) = (Vec::new(), Vec::new());
        for name in self.names(context) {
            let Some(source) = self.get(&name, context) else { continue };
            match &source.state {
                State::Opening => gone.push((name.clone(), format!("{name} is not open yet"))),
                State::Failed(why) => gone.push((name, why.clone())),
                State::Open(provider) => match provider.bind(context) {
                    Ok(bound) => open.push((name, bound.unwrap_or_else(|| Arc::clone(provider)))),
                    Err(unbound) => {
                        warn_aside(format!("SQL may not use {name}: {}", unbound.logged));
                        gone.push((name.clone(), format!("{name}: {}", unbound.told)));
                    }
                },
            }
        }
        (open, gone)
    }

    /// Whoever it is for.
    pub fn entry(&self, name: &str) -> Option<Arc<ServedDatabase>> {
        self.databases.read().expect("databases lock poisoned").get(name).cloned()
    }

    /// Lists `name`, which is opening until what this gives is given to `finish_opening` or `fail_opening`.
    pub fn add(&self, name: &str, include: Vec<Box<dyn Include>>) -> Result<Arc<ServedDatabase>, ServedError> {
        if name.is_empty() {
            return Err(ServedError::Unnamed);
        }
        let entry = Arc::new(ServedDatabase { state: State::Opening, include: include.into() });
        {
            let mut databases = self.databases.write().expect("databases lock poisoned");
            if databases.contains_key(name) {
                return Err(ServedError::AlreadyServed(name.to_owned()));
            }
            databases.insert(name.to_owned(), Arc::clone(&entry));
        }
        self.tell_of_change(|context| entry.is_for(context));
        Ok(entry)
    }

    /// `false` if `entry` has been removed.
    pub fn finish_opening(&self, name: &str, entry: &Arc<ServedDatabase>, database: Arc<dyn Provider>) -> bool {
        let schemas = schemas_of(&*database);
        let opened = self.settle(name, entry, State::Open(database));
        if opened {
            self.tell_to_look_again(name, &schemas);
        }
        opened
    }

    /// `why` is for clients to read. `false` if `entry` has been removed.
    pub fn fail_opening(&self, name: &str, entry: &Arc<ServedDatabase>, why: String) -> bool {
        let failed = self.settle(name, entry, State::Failed(why));
        if failed {
            self.tell_to_look_again(name, &[]);
        }
        failed
    }

    fn settle(&self, name: &str, entry: &Arc<ServedDatabase>, state: State) -> bool {
        {
            let mut databases = self.databases.write().expect("databases lock poisoned");
            let Some(served) = databases.get_mut(name).filter(|served| Arc::ptr_eq(served, entry)) else {
                return false;
            };
            *served = Arc::new(ServedDatabase { state, include: Arc::clone(&entry.include) });
        }
        self.settled.send_replace(());
        true
    }

    pub fn subscribe_to_settled(&self) -> watch::Receiver<()> {
        self.settled.subscribe()
    }

    /// What runs on it goes on, and a transaction that has used it may end.
    pub fn remove(&self, name: &str) -> Result<(), ServedError> {
        let removed = self.databases.write().expect("databases lock poisoned").remove(name);
        let removed = removed.ok_or_else(|| ServedError::NotServed(name.to_owned()))?;
        self.tell_of_change(|context| removed.is_for(context));
        self.settled.send_replace(());
        Ok(())
    }

    /// Each client `has_another` holds for has another list now.
    fn tell_of_change(&self, has_another: impl Fn(&Context) -> bool) {
        self.each_client(|client, _| {
            if has_another(&client.context) {
                let names = self.names(&client.context);
                let push =
                    vec![("t", FT_PUSH.into()), ("op", OP_CATALOGS_CHANGED.into()), ("catalogs", strings(&names))];
                let _ = client.outbound.send(encode(push, &[]));
            }
        });
    }

    fn each_client(&self, tell: impl Fn(&Client, &BTreeMap<i64, String>)) {
        self.clients.lock().expect("clients lock poisoned").retain(|client| {
            let Some(attached) = client.attached.upgrade() else {
                return false;
            };
            tell(client, &attached.lock().expect("attached lock poisoned"));
            true
        });
    }

    /// Serves `database` as `name`, to whom it was served before, from each client's next statement on, and tells
    /// those that have it open.
    pub fn replace(&self, name: &str, database: Arc<dyn Provider>) -> Result<(), ServedError> {
        self.put_in_place(name, database, None)
    }

    /// As `replace`, but to whom `include` allows, from the same statement on.
    pub fn replace_with_include(
        &self,
        name: &str,
        database: Arc<dyn Provider>,
        include: Vec<Box<dyn Include>>,
    ) -> Result<(), ServedError> {
        self.put_in_place(name, database, Some(include.into()))
    }

    fn put_in_place(
        &self,
        name: &str,
        database: Arc<dyn Provider>,
        include: Option<Arc<[Box<dyn Include>]>>,
    ) -> Result<(), ServedError> {
        let mut schemas = schemas_of(&*database);
        let is_for_others = include.is_some();
        let (before, now) = {
            let mut databases = self.databases.write().expect("databases lock poisoned");
            let served = databases.get_mut(name).ok_or_else(|| ServedError::NotServed(name.to_owned()))?;
            if let State::Open(before) = &served.state {
                schemas.extend(schemas_of(&**before));
            }
            let include = include.unwrap_or_else(|| Arc::clone(&served.include));
            let now = Arc::new(ServedDatabase { state: State::Open(database), include });
            (std::mem::replace(served, Arc::clone(&now)), now)
        };
        if is_for_others {
            self.tell_of_change(|context| before.is_for(context) != now.is_for(context));
        }
        schemas.sort_unstable();
        schemas.dedup();
        self.tell_to_look_again(name, &schemas);
        // Last, so that a client that waited is not told to look again at what it has just opened.
        self.settled.send_replace(());
        Ok(())
    }

    /// Refuses each client's next statement on `name` with `why`, until it is `replace`d.
    pub fn fail(&self, name: &str, why: String) -> Result<(), ServedError> {
        let schemas = {
            let mut databases = self.databases.write().expect("databases lock poisoned");
            let served = databases.get_mut(name).ok_or_else(|| ServedError::NotServed(name.to_owned()))?;
            let schemas = match &served.state {
                State::Open(before) => schemas_of(&**before),
                State::Opening | State::Failed(_) => Vec::new(),
            };
            *served = Arc::new(ServedDatabase { state: State::Failed(why), include: Arc::clone(&served.include) });
            schemas
        };
        self.tell_to_look_again(name, &schemas);
        Ok(())
    }

    /// No `schemas` stands for all of them.
    fn tell_to_look_again(&self, name: &str, schemas: &[String]) {
        let push = |ns: Option<i64>| {
            let mut push = vec![("t", FT_PUSH.into()), ("op", OP_CATALOG_INVALIDATED.into())];
            push.extend(ns.map(|ns| ("ns", ns.into())));
            push.push(("schemas", strings(schemas)));
            push
        };
        self.each_client(|client, attached| {
            for (ns, _) in attached.iter().filter(|(_, open)| *open == name) {
                let _ = client.outbound.send(encode(push(Some(*ns)), &[]));
            }
            if client.attached_invalidations && self.get(name, &client.context).is_some() {
                let lowest = attached.keys().next().copied();
                let _ = client.outbound.send(encode([push(lowest), vec![("catalog", name.into())]].concat(), &[]));
            }
        });
    }

    /// Once it has been greeted: nothing may reach a client before that.
    pub fn add_client(&self, attached: &Attached, context: Context, outbound: Outbound, attached_invalidations: bool) {
        let mut clients = self.clients.lock().expect("clients lock poisoned");
        clients.retain(|client| client.attached.strong_count() > 0);
        clients.push(Client { attached: Arc::downgrade(attached), context, outbound, attached_invalidations });
    }
}
