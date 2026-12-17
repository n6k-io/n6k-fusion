use std::any::Any;

use datafusion::error::DataFusionError;

use n6k_fusion_core::error::{ErrorKind, ProviderError};
use n6k_fusion_core::transaction::NotAllowed;
use n6k_fusion_core::types::{ColumnError, TypeError};

/// An error that ends a link, spelled as DuckDB's `Exception::ExceptionTypeToString`.
#[derive(Debug)]
pub struct LinkError {
    pub exception_type: &'static str,
    pub message: String,
}

/// Logs what a task panicked with, which is for the host alone.
pub fn log_panic(what: &str, panic: &(dyn Any + Send)) {
    let said = panic.downcast_ref::<String>().map(String::as_str).or_else(|| panic.downcast_ref::<&str>().copied());
    log::error!(target: "n6k_fusion", "{what} panicked: {}", said.unwrap_or("with no message"));
}

impl LinkError {
    pub fn not_implemented(message: impl Into<String>) -> Self {
        Self { exception_type: "Not implemented", message: message.into() }
    }

    pub fn permission(message: impl Into<String>) -> Self {
        Self { exception_type: "Permission", message: message.into() }
    }

    pub fn refused(what: impl std::fmt::Display) -> Self {
        Self::permission(format!("n6k-fusion refuses {what}"))
    }

    pub fn interrupted(message: impl Into<String>) -> Self {
        Self { exception_type: "INTERRUPT", message: message.into() }
    }

    pub fn idle(timeout: std::time::Duration) -> Self {
        Self {
            exception_type: "TransactionContext",
            message: format!("the transaction waited {timeout:?} for its client, so it was rolled back"),
        }
    }

    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self { exception_type: "Invalid Input", message: message.into() }
    }
}

impl From<DataFusionError> for LinkError {
    fn from(e: DataFusionError) -> Self {
        let source = match e.find_root() {
            DataFusionError::External(source) => source,
            DataFusionError::ResourcesExhausted(said) => {
                return Self {
                    exception_type: "Out of Memory",
                    message: format!("n6k-fusion is out of memory: {said}"),
                };
            }
            _ => return Self::invalid_input(e.to_string()),
        };
        let exception_type = match source.downcast_ref::<ProviderError>().map(|e| e.kind) {
            Some(ErrorKind::Constraint) => "Constraint",
            Some(ErrorKind::Transaction) => "TransactionContext",
            Some(ErrorKind::Permission) => "Permission",
            Some(ErrorKind::NotImplemented) => "Not implemented",
            Some(ErrorKind::Down | ErrorKind::Unavailable) => "IO",
            Some(ErrorKind::Other) | None => "Invalid Input",
        };
        Self { exception_type, message: source.to_string() }
    }
}

impl From<TypeError> for LinkError {
    fn from(e: TypeError) -> Self {
        match e {
            TypeError::Unsupported(_) => Self::not_implemented(e.to_string()),
            _ => Self::invalid_input(e.to_string()),
        }
    }
}

impl From<ColumnError> for LinkError {
    fn from(e: ColumnError) -> Self {
        Self::not_implemented(e.to_string())
    }
}

impl From<NotAllowed> for LinkError {
    fn from(e: NotAllowed) -> Self {
        Self { exception_type: "TransactionContext", message: e.to_string() }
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
            (ErrorKind::Other, "Invalid Input"),
        ] {
            let error = ProviderError { kind, message: "said".to_owned() };
            let error = DataFusionError::External(Box::new(error)).context("while scanning");
            let error = LinkError::from(error);
            assert_eq!((error.exception_type, error.message.as_str()), (exception_type, "said"));
        }
    }
}
