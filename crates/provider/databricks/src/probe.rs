use std::sync::Arc;

use n6k_fusion_common::probe::{self, Failed, Failure};
use tokio::sync::OnceCell;
use url::Url;

use crate::client::{Settings, Workspace};

/// Whether `workspace`, opened by `settings` if it is not yet, takes its login and has its warehouse, which may be
/// stopped and stays so.
pub async fn check(settings: &Settings, workspace: &OnceCell<Arc<Workspace>>) -> Result<(), Failed> {
    probe::within(async {
        let other = |why: String| (Failure::Other, why);
        let url = Url::parse(&settings.url).map_err(|_| other("its host is not one".to_owned()))?;
        let host = url.host_str().ok_or_else(|| other("its host is not one".to_owned()))?;
        probe::resolve(&settings.block_networks, host, url.port_or_known_default().unwrap_or(443)).await?;
        let workspace = workspace.get_or_try_init(|| Workspace::open(settings.clone())).await.map_err(other)?;
        workspace.check().await
    })
    .await
}
