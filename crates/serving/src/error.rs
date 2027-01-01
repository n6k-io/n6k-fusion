use std::any::Any;

use n6k_fusion_common::memory::Exhausted;
use n6k_fusion_protocol::provider::{Error, ErrorKind};

/// An error that ends a link, spelled as DuckDB's `Exception::ExceptionTypeToString`.
#[derive(Debug)]
pub struct LinkError {
    pub exception_type: &'static str,
    pub message: String,
    pub is_bug: bool,
    /// One that servers share, which leaves no room now.
    pub is_limit: bool,
}

/// Logs what a task panicked with, which is for the host alone.
pub fn log_panic(what: &str, panic: &(dyn Any + Send)) {
    let said = panic.downcast_ref::<String>().map(String::as_str).or_else(|| panic.downcast_ref::<&str>().copied());
    log::error!(target: "n6k_fusion", "{what} panicked: {}", said.unwrap_or("with no message"));
}

/// The host's logging may wait for a lock, and who has that may wait for one the caller has: it is done on a thread of
/// its own.
pub fn warn_aside(said: String) {
    std::thread::spawn(move || log::warn!(target: "n6k_fusion", "{said}"));
}

impl LinkError {
    pub fn not_implemented(message: impl Into<String>) -> Self {
        Self { exception_type: "Not implemented", message: message.into(), is_bug: false, is_limit: false }
    }

    pub fn permission(message: impl Into<String>) -> Self {
        Self { exception_type: "Permission", message: message.into(), is_bug: false, is_limit: false }
    }

    pub fn refused(what: impl std::fmt::Display) -> Self {
        Self::permission(format!("n6k-fusion refuses {what}"))
    }

    pub fn interrupted(message: impl Into<String>) -> Self {
        Self { exception_type: "INTERRUPT", message: message.into(), is_bug: false, is_limit: false }
    }

    pub fn idle(timeout: std::time::Duration) -> Self {
        Self {
            exception_type: "TransactionContext",
            message: format!("the transaction waited {timeout:?} for its client, so it was rolled back"),
            is_bug: false,
            is_limit: false,
        }
    }

    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self { exception_type: "Invalid Input", message: message.into(), is_bug: false, is_limit: false }
    }

    pub fn bug(message: impl Into<String>) -> Self {
        Self { is_bug: true, ..Self::invalid_input(message) }
    }
}

impl From<Error> for LinkError {
    fn from(Error { kind, message }: Error) -> Self {
        let exception_type = match kind {
            ErrorKind::Constraint => "Constraint",
            ErrorKind::Transaction => "TransactionContext",
            ErrorKind::Permission => "Permission",
            ErrorKind::NotImplemented => "Not implemented",
            ErrorKind::Down | ErrorKind::Unavailable | ErrorKind::Limited | ErrorKind::Internal => "IO",
            ErrorKind::Upstream => "Executor",
            ErrorKind::Conversion => "Conversion",
            ErrorKind::OutOfRange => "Out of Range",
            ErrorKind::Exhausted => "Out of Memory",
            ErrorKind::Invalid | ErrorKind::Other => "Invalid Input",
        };
        let message = match kind {
            ErrorKind::Exhausted => format!("n6k-fusion is out of memory: {message}"),
            _ => message,
        };
        Self { exception_type, message, is_bug: kind == ErrorKind::Internal, is_limit: kind == ErrorKind::Limited }
    }
}

impl From<Exhausted> for LinkError {
    fn from(error: Exhausted) -> Self {
        Error::from(error).into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spells_provider_errors_as_duckdb_does() {
        for (kind, exception_type) in [
            (ErrorKind::Constraint, "Constraint"),
            (ErrorKind::Transaction, "TransactionContext"),
            (ErrorKind::Permission, "Permission"),
            (ErrorKind::NotImplemented, "Not implemented"),
            (ErrorKind::Unavailable, "IO"),
            (ErrorKind::Limited, "IO"),
            (ErrorKind::Internal, "IO"),
            (ErrorKind::Upstream, "Executor"),
            (ErrorKind::Conversion, "Conversion"),
            (ErrorKind::OutOfRange, "Out of Range"),
            (ErrorKind::Other, "Invalid Input"),
        ] {
            let error = LinkError::from(Error::new(kind, "said"));
            assert_eq!((error.exception_type, error.message.as_str()), (exception_type, "said"));
            assert_eq!(error.is_bug, kind == ErrorKind::Internal);
            assert_eq!(error.is_limit, kind == ErrorKind::Limited);
        }
    }
}
