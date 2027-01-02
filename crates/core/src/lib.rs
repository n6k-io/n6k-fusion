//! A provider made of providers, each served under a catalog's name. A plan of one of them goes there as it came, but for
//! that name. One of several is split: each is sent what it can run of it, and the rest runs here over their rows.

mod lent;
mod parts;
mod split;
mod transaction;

use std::sync::{Arc, Mutex, RwLock};

use async_trait::async_trait;
use n6k_fusion_protocol::limits::{DatabaseLimits, distinct};
use n6k_fusion_protocol::provider::{
    Commits, Context, Error, ErrorKind, GrantSpec, Problems, Provider, RpcSignature, Supported, Supports, Table,
    Transaction, Unbound, Unservable,
};

pub use crate::lent::Lent;
use crate::transaction::Begun;

type Named = (String, Arc<dyn Provider>);

/// Clones share what is served.
#[derive(Clone, Default)]
pub struct Core {
    providers: Arc<RwLock<Arc<[Named]>>>,
    /// Rows a statement may read as a table of `lent::SCHEMA`, by the name of its catalog. No one is told of them.
    lent: Arc<Mutex<Vec<Named>>>,
}

impl Core {
    pub fn new(providers: Vec<Named>) -> Self {
        Self { providers: Arc::new(RwLock::new(providers.into())), lent: Arc::default() }
    }

    /// In place of what was: transactions that are open read these from now on.
    pub fn serve(&self, providers: Vec<Named>) {
        *self.providers.write().expect("providers lock poisoned") = providers.into();
    }

    fn providers(&self) -> Arc<[Named]> {
        Arc::clone(&self.providers.read().expect("providers lock poisoned"))
    }

    /// Of those served as `catalogs`.
    pub fn limits_of<'a>(&self, catalogs: impl Iterator<Item = &'a str>) -> Vec<Arc<DatabaseLimits>> {
        distinct(catalogs.filter_map(|catalog| self.named(catalog)).flat_map(|provider| provider.limits()))
    }

    /// The provider served as `catalog`.
    fn named(&self, catalog: &str) -> Option<Arc<dyn Provider>> {
        let of = |(name, provider): &Named| (name == catalog).then(|| Arc::clone(provider));
        let served = self.providers().iter().find_map(of);
        served.or_else(|| self.lent.lock().expect("lent lock poisoned").iter().find_map(of))
    }
}

#[async_trait]
impl Provider for Core {
    fn tables(&self) -> Vec<Table> {
        let of = |(name, provider): &Named| {
            let tables = provider.tables().into_iter();
            tables.map(|table| Table { catalog: Some(name.clone()), ..table }).collect::<Vec<_>>()
        };
        self.providers().iter().flat_map(of).collect()
    }

    fn unservable(&self) -> Vec<Unservable> {
        self.providers().iter().flat_map(|(_, provider)| provider.unservable()).collect()
    }

    async fn set_grants(&self, _: Vec<GrantSpec>) -> Result<Problems, Error> {
        Err(Error::not_implemented("grants are set on each of a server's providers, or on one of its catalogs"))
    }

    /// What runs here, over the rows of its providers.
    async fn supports(&self, asked: &Supports) -> Supported {
        n6k_fusion_scan::supports(asked)
    }

    /// Each as its own: one that has none refuses what would need them.
    fn commits(&self) -> Commits {
        Commits::Transactions
    }

    fn limits(&self) -> Vec<Arc<DatabaseLimits>> {
        distinct(self.providers().iter().flat_map(|(_, provider)| provider.limits()))
    }

    fn rpcs(&self) -> Vec<RpcSignature> {
        self.providers().iter().flat_map(|(_, provider)| provider.rpcs()).collect()
    }

    async fn reopened(&self) -> Result<Option<(Arc<dyn Provider>, Problems)>, Error> {
        let (mut providers, mut problems, mut changed) = (Vec::new(), Problems::new(), false);
        for (name, provider) in self.providers().iter() {
            let now = match provider.reopened().await.map_err(|error| of_provider(name, &[], error))? {
                Some((now, more)) => {
                    changed = true;
                    problems.extend(more);
                    now
                }
                None => Arc::clone(provider),
            };
            providers.push((name.clone(), now));
        }
        Ok(changed.then(|| (Arc::new(Self::new(providers)) as Arc<dyn Provider>, problems)))
    }

    fn bind(&self, context: &Context) -> Result<Option<Arc<dyn Provider>>, Unbound> {
        let providers = self.providers();
        let bound = providers.iter().map(|(name, provider)| {
            Ok((name.clone(), provider.bind(context)?.unwrap_or_else(|| Arc::clone(provider))))
        });
        Ok(Some(Arc::new(Self::new(bound.collect::<Result<_, _>>()?))))
    }

    async fn begin(&self, single_read: bool) -> Result<Box<dyn Transaction>, Error> {
        Ok(Box::new(Begun::new(self.clone(), single_read)))
    }
}

/// `error`, of what is served as `name` while it ran on `tables`: it says which, if that is down or said it.
fn of_provider(name: &str, tables: &[String], error: Error) -> Error {
    let Error { kind, message } = error;
    match kind {
        ErrorKind::Down => Error::new(ErrorKind::Unavailable, format!("{name:?} is unavailable: {message}")),
        ErrorKind::Upstream if tables.is_empty() => Error::new(kind, format!("{name}: {message}")),
        ErrorKind::Upstream => Error::new(kind, format!("{name} ({}): {message}", tables.join(", "))),
        _ => Error { kind, message },
    }
}
