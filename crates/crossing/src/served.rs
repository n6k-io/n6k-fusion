//! What a server serves, and to whom.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::Duration;

use n6k_fusion_core::database::{Database, DatabaseError};
use n6k_fusion_core::memory::ServerMemory;
use crate::event::Events;
use crate::frame::{FT_PUSH, OP_CATALOG_INVALIDATED, encode, strings};
use crate::stream::Outbound;

/// The names of the databases a connection has open, by `ns`.
pub type Attached = Arc<Mutex<BTreeMap<i64, String>>>;

struct Client {
    attached: Weak<Mutex<BTreeMap<i64, String>>>,
    outbound: Outbound,
}

/// The server's databases by the name a client's `OPEN` names, and its connections.
#[derive(Default)]
pub struct Served {
    pub memory: Arc<ServerMemory>,
    /// How long a transaction may wait for its client.
    pub idle_timeout: Option<Duration>,
    pub events: Events,
    databases: RwLock<BTreeMap<String, Arc<dyn Database>>>,
    clients: Mutex<Vec<Client>>,
}

impl Served {
    pub fn within(memory: ServerMemory, idle_timeout: Option<Duration>, events: Events) -> Self {
        Self { memory: Arc::new(memory), idle_timeout, events, ..Self::default() }
    }

    pub fn names(&self) -> Vec<String> {
        self.databases.read().expect("databases lock poisoned").keys().cloned().collect()
    }

    pub fn get(&self, name: &str) -> Option<Arc<dyn Database>> {
        self.databases.read().expect("databases lock poisoned").get(name).cloned()
    }

    pub fn add(&self, name: &str, database: Arc<dyn Database>) -> Result<(), DatabaseError> {
        let mut databases = self.databases.write().expect("databases lock poisoned");
        if databases.contains_key(name) {
            return Err(DatabaseError::Served(name.to_owned()));
        }
        databases.insert(name.to_owned(), database);
        Ok(())
    }

    /// Serves `database` as `name` from each client's next statement on, and tells those that have it open.
    pub fn replace(&self, name: &str, database: Arc<dyn Database>) {
        let mut schemas = database.schemas();
        let before = self.databases.write().expect("databases lock poisoned").insert(name.to_owned(), database);
        schemas.extend(before.iter().flat_map(|before| before.schemas()));
        schemas.sort_unstable();
        schemas.dedup();
        self.clients.lock().expect("clients lock poisoned").retain(|client| {
            let Some(attached) = client.attached.upgrade() else {
                return false;
            };
            for (ns, _) in attached.lock().expect("attached lock poisoned").iter().filter(|(_, open)| *open == name) {
                let _ = client.outbound.send(encode(
                    vec![
                        ("t", FT_PUSH.into()),
                        ("op", OP_CATALOG_INVALIDATED.into()),
                        ("ns", (*ns).into()),
                        ("schemas", strings(&schemas)),
                    ],
                    &[],
                ));
            }
            true
        });
    }

    pub fn connected(&self, attached: &Attached, outbound: Outbound) {
        let mut clients = self.clients.lock().expect("clients lock poisoned");
        clients.retain(|client| client.attached.strong_count() > 0);
        clients.push(Client { attached: Arc::downgrade(attached), outbound });
    }
}
