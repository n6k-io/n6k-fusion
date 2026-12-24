use std::sync::Arc;

use async_trait::async_trait;
use n6k_fusion_common::net::BlockNetworks;
use n6k_fusion_protocol::provider::Provider as _;
use n6k_fusion_provider_n6k::{Listener, N6kProvider, Remote, WebSocket};
use n6k_fusion_provider_narrowed::Narrowed;
use serde_yaml_ng::Value;
use tokio::time::sleep;
use tracing::debug;

use super::{Connection, Kind, Opened, Reading, Shared, Watch};
use crate::catalogs;
use crate::config::fields::Fields;

pub const KIND: Kind = Kind { key: "n6k", known: "n6k, max_downtime", parse };

const FIRST_WAIT: std::time::Duration = std::time::Duration::from_secs(1);
const LONGEST_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

#[derive(Clone, Debug, PartialEq)]
pub struct N6k {
    pub url: String,
    pub token: String,
    pub catalog: String,
    pub block: BlockNetworks,
}

impl N6k {
    fn remote(&self) -> Result<Arc<Remote>, String> {
        Ok(Remote::new(WebSocket::new(&self.url)?.blocking(self.block.clone()), &self.token))
    }
}

fn parse(
    reading: &Reading<'_>,
    _: &str,
    name: Option<&str>,
    value: Value,
    fields: &mut Fields,
) -> Result<Arc<dyn Connection>, String> {
    let n6k = n6k_of(name, &fields.at("n6k"), value)?;
    Ok(Arc::new(N6k { block: reading.block_networks(), ..n6k }))
}

#[async_trait]
impl Connection for N6k {
    async fn open(&self, _: &str, shared: Option<Shared>) -> Result<Opened, String> {
        let remote = match shared.and_then(|shared| shared.downcast::<Remote>().ok()) {
            Some(remote) => remote,
            None => self.remote()?,
        };
        let listener = Listener::new(&remote);
        listener.add(&self.catalog).await.map_err(|e| e.to_string())?;
        let open = N6kProvider::open(&remote, &self.catalog).await.map_err(|e| e.to_string())?;
        let outage = Some(open.outage());
        // The remote takes no row filters: its grants are applied here.
        open.set_grants(catalogs::everything()).await.map_err(|e| e.to_string())?;
        let database = Arc::new(Narrowed::new(Arc::new(open)));
        let watch = N6kWatch { remote, catalog: self.catalog.clone(), listener: Some(Arc::new(listener)) };
        Ok(Opened { database, watch: Box::new(watch), outage })
    }

    async fn share(&self) -> Result<Option<Shared>, String> {
        Ok(Some(self.remote()?))
    }

    fn of(self: Arc<Self>, source: &str, of: Option<&str>) -> Result<Arc<dyn Connection>, String> {
        match of {
            Some(catalog) => Ok(Arc::new(N6k { catalog: catalog.to_owned(), ..(*self).clone() })),
            None if self.catalog.is_empty() => Err(format!("{source} has no catalog: name one, as {source}.<catalog>")),
            None => Ok(self),
        }
    }
}

pub struct N6kWatch {
    pub remote: Arc<Remote>,
    pub catalog: String,
    /// `None` while it is started again.
    pub listener: Option<Arc<Listener>>,
}

#[async_trait]
impl Watch for N6kWatch {
    async fn changed(&mut self, name: &str) -> Result<(), String> {
        if let Some(heard) = &self.listener {
            if heard.next().await.is_some() {
                return Ok(());
            }
            self.listener = None;
            return Err("what listens for its schema changes has stopped, and is started again".to_owned());
        }
        let mut wait = FIRST_WAIT;
        loop {
            let again = Arc::new(Listener::new(&self.remote));
            match again.add(&self.catalog).await {
                Ok(()) => {
                    self.listener = Some(again);
                    return Ok(());
                }
                Err(why) => debug!("{name}: what listens for its schema changes cannot start again: {why}"),
            }
            sleep(wait).await;
            wait = (wait * 2).min(LONGEST_WAIT);
        }
    }
}

fn n6k_of(name: Option<&str>, at: &str, value: Value) -> Result<N6k, String> {
    let (url, token, catalog) = match value {
        Value::String(url) => (url, None, None),
        value => {
            let mut fields = Fields::new(at, value)?;
            let given = (fields.required("url")?, fields.text("token")?, fields.text("catalog")?);
            fields.finish("url, token, catalog")?;
            given
        }
    };
    WebSocket::new(&url).map_err(|e| format!("{at}: {e}"))?;
    let catalog = catalog.or(name.map(str::to_owned)).unwrap_or_default();
    Ok(N6k { url, token: token.unwrap_or_default(), catalog, block: BlockNetworks::default() })
}
