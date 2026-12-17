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
    /// What a database is kept in cannot be reached. Its message does not say which database: `unavailable` does.
    Down,
    /// As `Down`, and says which.
    Unavailable,
    Other,
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct ProviderError {
    pub kind: ErrorKind,
    pub message: String,
}

/// `error`, which says that `name` is unavailable if it is of kind `Down`.
pub fn unavailable(name: &str, error: DataFusionError) -> DataFusionError {
    let DataFusionError::External(source) = error.find_root() else {
        return error;
    };
    match source.downcast_ref::<ProviderError>() {
        Some(ProviderError { kind: ErrorKind::Down, message }) => {
            ProviderError::of(ErrorKind::Unavailable, format!("{name:?} is unavailable: {message}"))
        }
        _ => error,
    }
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
