//! Errors an upstream reports, in terms any database shares.

use datafusion::error::DataFusionError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    Constraint,
    /// The transaction cannot go on, e.g. it conflicts with another.
    Transaction,
    /// A grant does not allow it.
    Permission,
    NotImplemented,
    Other,
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct ProviderError {
    pub kind: ErrorKind,
    pub message: String,
}

impl ProviderError {
    pub fn of(kind: ErrorKind, message: impl Into<String>) -> DataFusionError {
        DataFusionError::External(Box::new(Self { kind, message: message.into() }))
    }

    pub fn broken_policy(verb: &str, schema: &str, table: &str) -> DataFusionError {
        Self::of(ErrorKind::Permission, format!("a row breaks the {verb} policy on {schema}.{table}"))
    }

    /// A row a client asked back, which its `select` grant hides.
    pub fn hidden_returned(schema: &str, table: &str) -> DataFusionError {
        let message = format!("RETURNING would show a row the select policy on {schema}.{table} hides");
        Self::of(ErrorKind::Permission, message)
    }
}
