//! Each kind of source a catalog connects to: how its config is read, how it opens, and how it is watched.

pub mod databricks;
pub mod duckdb;
pub mod files;
pub mod mysql;
pub mod n6k;
pub mod postgres;

use std::any::Any;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use n6k_fusion_common::net::BlockNetworks;
use n6k_fusion_common::outage::Outage;
use n6k_fusion_protocol::provider::Provider;
use n6k_fusion_provider_files::Settings;
use serde_yaml_ng::Value;

use crate::config::fields::Fields;

/// What it has to be reached at, if anything, tells whether it can be.
pub type Reached = Option<Arc<Outage>>;

/// What catalogs of one source share.
pub type Shared = Arc<dyn Any + Send + Sync>;

#[async_trait]
pub trait Watch: Send {
    /// Waits until it may have changed. An error says why a change would now go unheard; the next call waits until it
    /// would be heard again.
    async fn changed(&mut self, name: &str) -> Result<(), String>;
}

pub struct Still;

#[async_trait]
impl Watch for Still {
    async fn changed(&mut self, _name: &str) -> Result<(), String> {
        std::future::pending().await
    }
}

pub struct Polled(pub Duration);

#[async_trait]
impl Watch for Polled {
    async fn changed(&mut self, _name: &str) -> Result<(), String> {
        tokio::time::sleep(self.0).await;
        Ok(())
    }
}

pub struct Opened {
    pub database: Arc<dyn Provider>,
    pub watch: Box<dyn Watch>,
    pub outage: Reached,
}

/// What a catalog connects to.
#[async_trait]
pub trait Connection: Any + Send + Sync {
    /// As the catalog `name`; `shared` is what `share` made for its source.
    async fn open(&self, name: &str, shared: Option<Shared>) -> Result<Opened, String>;

    /// How long `open` may take.
    fn opens(&self) -> Duration {
        Duration::from_secs(60)
    }

    /// What every catalog of its source shares, made once for them all.
    async fn share(&self) -> Result<Option<Shared>, String> {
        Ok(None)
    }

    /// It, for a catalog that names it as `source.of`, or `source` alone where `of` is `None`.
    fn of(self: Arc<Self>, source: &str, of: Option<&str>) -> Result<Arc<dyn Connection>, String>;

    /// Why it cannot have a `max_downtime`.
    fn unnoticed(&self) -> Option<&'static str> {
        None
    }
}

/// What a kind's config is read with.
pub struct Reading<'a> {
    /// A file's relative path is from it.
    pub base: &'a Path,
    pub auth: &'a Settings,
    /// Local files, internal networks and the environment are not reached.
    pub sandbox: bool,
}

impl Reading<'_> {
    pub fn block_networks(&self) -> BlockNetworks {
        if self.sandbox { BlockNetworks::sandbox() } else { BlockNetworks::default() }
    }
}

pub struct Kind {
    pub key: &'static str,
    /// The fields it is among that it takes, as an error lists them.
    pub known: &'static str,
    /// `name`: the catalog's, or `None` in `sources`. `fields` are the others beside it.
    #[allow(clippy::type_complexity)]
    pub parse: fn(&Reading<'_>, &str, Option<&str>, Value, &mut Fields) -> Result<Arc<dyn Connection>, String>,
}

pub const KINDS: &[Kind] = &[postgres::KIND, files::KIND, n6k::KIND, duckdb::KIND, mysql::KIND, databricks::KIND];
