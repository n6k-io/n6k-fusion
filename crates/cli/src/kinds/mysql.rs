use std::sync::Arc;

use async_trait::async_trait;
use n6k_fusion_common::net::BlockNetworks;
use n6k_fusion_provider_mysql::MySqlProvider;
use serde_yaml_ng::Value;
use url::Url;

use super::{Connection, Kind, Opened, Reading, Shared, Still};
use crate::config::fields::Fields;

pub const KIND: Kind = Kind { key: "mysql", known: "mysql", parse };

#[derive(Clone, Debug, PartialEq)]
pub struct MySql {
    pub url: String,
    pub block: BlockNetworks,
}

fn parse(
    reading: &Reading<'_>,
    _: &str,
    _: Option<&str>,
    value: Value,
    fields: &mut Fields,
) -> Result<Arc<dyn Connection>, String> {
    let at = fields.at("mysql");
    let Value::String(url) = value else {
        return Err(format!("{at} must be a mysql:// URL"));
    };
    match Url::parse(&url) {
        Ok(parsed) if parsed.scheme() == "mysql" => Ok(Arc::new(MySql { url, block: reading.block_networks() })),
        Ok(_) => Err(format!("{at}: its URL must start with mysql://")),
        Err(_) => Err(format!("{at}: it is not a URL")),
    }
}

#[async_trait]
impl Connection for MySql {
    async fn open(&self, _: &str, _: Option<Shared>) -> Result<Opened, String> {
        let database = MySqlProvider::connect(&self.url, None, &self.block).await?;
        Ok(Opened { database: Arc::new(database), watch: Box::new(Still), outage: None })
    }

    fn of(self: Arc<Self>, source: &str, of: Option<&str>) -> Result<Arc<dyn Connection>, String> {
        match of {
            Some(_) => Err(format!("{source} is a MySQL server, which is one catalog: name it as {source}")),
            None => Ok(self),
        }
    }

    fn unnoticed(&self) -> Option<&'static str> {
        Some("nothing watches MySQL")
    }
}
