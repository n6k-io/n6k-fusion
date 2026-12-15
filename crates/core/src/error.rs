//! Errors an upstream reports, in terms any database shares.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    Constraint,
    /// The transaction cannot go on, e.g. it conflicts with another.
    Transaction,
    Other,
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct ProviderError {
    pub kind: ErrorKind,
    pub message: String,
}
