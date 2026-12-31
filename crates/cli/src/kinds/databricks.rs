use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use n6k_fusion_provider_databricks::{Auth, DatabricksProvider, Settings, Workspace};
use serde_yaml_ng::Value;
use tokio::sync::OnceCell;
use url::Url;

use super::{Connection, Kind, Opened, Reading, Shared, Still};
use crate::config::fields::Fields;

pub const KIND: Kind = Kind { key: "databricks", known: "databricks", parse };

#[derive(Clone)]
pub struct Databricks {
    pub settings: Settings,
    /// `None` for a source whose catalogs name theirs.
    pub catalog: Option<String>,
    /// One for all the catalogs of a source, however each is opened: a refresh token may be good for one use.
    workspace: Arc<OnceCell<Arc<Workspace>>>,
}

fn parse(
    reading: &Reading<'_>,
    _: &str,
    name: Option<&str>,
    value: Value,
    fields: &mut Fields,
) -> Result<Arc<dyn Connection>, String> {
    let at = fields.at("databricks");
    let mut fields = Fields::new(&at, value)?;
    let host = fields.required("host")?;
    let is_host = Url::parse(&format!("https://{host}")).is_ok_and(|url| {
        url.host_str().is_some_and(|parsed| parsed.eq_ignore_ascii_case(&host)) && url.port().is_none()
    });
    if !is_host {
        return Err(format!("{at}.host must be a hostname alone, such as dbc-a1b2c3d4-e5f6.cloud.databricks.com"));
    }
    let warehouse = fields.required("warehouse")?;
    let mut given = |key| Ok::<_, String>(fields.text(key)?.filter(|text| !text.is_empty()));
    let (token, client_id, client_secret, refresh_token) =
        (given("token")?, given("client_id")?, given("client_secret")?, given("refresh_token")?);
    let auth = match (token, client_id, client_secret, refresh_token) {
        (Some(token), None, None, None) => Auth::Token(token),
        (None, Some(client_id), client_secret, Some(refresh_token)) => {
            Auth::Refresh { client_id, client_secret, refresh_token }
        }
        _ => return Err(format!("{at} must have either token, or client_id and refresh_token")),
    };
    let catalog = given("catalog")?;
    fields.finish("host, warehouse, catalog, token, client_id, client_secret, refresh_token")?;
    if name.is_some() && catalog.is_none() {
        return Err(format!("{at}.catalog is missing"));
    }
    let settings =
        Settings { url: format!("https://{host}"), warehouse, auth, block_networks: reading.block_networks() };
    Ok(Arc::new(Databricks { settings, catalog, workspace: Arc::default() }))
}

#[async_trait]
impl Connection for Databricks {
    async fn open(&self, _: &str, _: Option<Shared>) -> Result<Opened, String> {
        let catalog = self.catalog.as_ref().ok_or("it names no catalog")?;
        let workspace = self.workspace.get_or_try_init(|| Workspace::open(self.settings.clone())).await?;
        let database = DatabricksProvider::open(Arc::clone(workspace), catalog).await?;
        Ok(Opened { database: Arc::new(database), watch: Box::new(Still), outage: None })
    }

    /// Its warehouse may have to start first.
    fn opens(&self) -> Duration {
        Duration::from_secs(600)
    }

    fn of(self: Arc<Self>, source: &str, of: Option<&str>) -> Result<Arc<dyn Connection>, String> {
        match (of, &self.catalog) {
            (Some(catalog), _) => Ok(Arc::new(Self { catalog: Some(catalog.to_owned()), ..(*self).clone() })),
            (None, Some(_)) => Ok(self),
            (None, None) => Err(format!("{source} names no catalog: name one of its as {source}.main")),
        }
    }

    fn unnoticed(&self) -> Option<&'static str> {
        Some("nothing watches Databricks")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalogs_of_a_source_share_a_login() {
        let settings = Settings {
            url: "https://h".to_owned(),
            warehouse: "w".to_owned(),
            auth: Auth::Token("t".to_owned()),
            block_networks: Default::default(),
        };
        let source = Arc::new(Databricks { settings, catalog: None, workspace: Arc::default() });
        let of = |catalog| {
            let of: Arc<dyn std::any::Any + Send + Sync> = Arc::clone(&source).of("dbx", Some(catalog)).unwrap();
            of.downcast::<Databricks>().unwrap()
        };
        let (a, b) = (of("a"), of("b"));
        assert_eq!((a.catalog.as_deref(), b.catalog.as_deref()), (Some("a"), Some("b")));
        assert!(Arc::ptr_eq(&a.workspace, &b.workspace));
    }
}
