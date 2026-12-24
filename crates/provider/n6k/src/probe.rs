use std::sync::Arc;

use n6k_fusion_common::probe::{self, Failed, Failure};

use crate::client::{Remote, RemoteError};

/// Whether the remote opens `catalog`.
pub async fn check(remote: &Arc<Remote>, catalog: &str) -> Result<(), Failed> {
    probe::within(async {
        remote.lend(catalog).await.map(drop).map_err(|error| {
            let kind = match &error {
                RemoteError::NotServed(_) => Failure::NotFound,
                RemoteError::Said { kind, .. } if kind == "Permission" => Failure::Auth,
                RemoteError::Lost(why) if why.contains("blocked network") => Failure::Blocked,
                RemoteError::Lost(_) => Failure::Unreachable,
                RemoteError::Said { .. } | RemoteError::Unexpected(_) => Failure::Other,
            };
            (kind, error.to_string())
        })
    })
    .await
}
