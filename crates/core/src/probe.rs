//! Whether a source can be reached, and the names in it, before it is opened.

use std::future::Future;
use std::time::Duration;

use crate::net::BlockNetworks;

pub const CHECKS: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    Unreachable,
    Auth,
    NotFound,
    Blocked,
    Timeout,
    Other,
}

impl Failure {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unreachable => "unreachable",
            Self::Auth => "auth",
            Self::NotFound => "not_found",
            Self::Blocked => "blocked",
            Self::Timeout => "timeout",
            Self::Other => "other",
        }
    }
}

pub type Failed = (Failure, String);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Found {
    Table,
    View,
    File,
    Folder,
}

impl Found {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::View => "view",
            Self::File => "file",
            Self::Folder => "folder",
        }
    }
}

pub async fn within<T>(checking: impl Future<Output = Result<T, Failed>>) -> Result<T, Failed> {
    match tokio::time::timeout(CHECKS, checking).await {
        Ok(checked) => checked,
        Err(_) => Err((Failure::Timeout, format!("no answer within {}s", CHECKS.as_secs()))),
    }
}

/// `host`'s addresses outside `block`: `Blocked` where it resolves into it, `Unreachable` where it does not resolve.
pub async fn resolve(block: &BlockNetworks, host: &str, port: u16) -> Result<Vec<std::net::SocketAddr>, Failed> {
    match block.resolve(host, port).await {
        Ok(found) => Ok(found),
        Err(why) => match BlockNetworks::default().resolve(host, port).await {
            Ok(_) => Err((Failure::Blocked, why)),
            Err(why) => Err((Failure::Unreachable, why)),
        },
    }
}
