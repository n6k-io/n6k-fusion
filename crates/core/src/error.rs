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
    /// What a database fusion reads from said, which fusion passes on.
    Upstream,
    Other,
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct ProviderError {
    pub kind: ErrorKind,
    pub message: String,
}

/// `error`, of the database served as `name` while it ran on `tables`: it says which, if the database is down or said it.
pub fn of_database(name: &str, tables: &[String], error: DataFusionError) -> DataFusionError {
    let DataFusionError::External(source) = error.find_root() else {
        return error;
    };
    match source.downcast_ref::<ProviderError>() {
        Some(ProviderError { kind: ErrorKind::Down, message }) => {
            ProviderError::of(ErrorKind::Unavailable, format!("{name:?} is unavailable: {message}"))
        }
        Some(ProviderError { kind: ErrorKind::Upstream, message }) if tables.is_empty() => {
            ProviderError::of(ErrorKind::Upstream, format!("{name}: {message}"))
        }
        Some(ProviderError { kind: ErrorKind::Upstream, message }) => {
            ProviderError::of(ErrorKind::Upstream, format!("{name} ({}): {message}", tables.join(", ")))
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

#[cfg(test)]
mod tests {
    use super::*;

    fn said(error: DataFusionError) -> (ErrorKind, String) {
        let DataFusionError::External(source) = error.find_root() else { panic!("{error}") };
        let error = source.downcast_ref::<ProviderError>().unwrap();
        (error.kind, error.message.clone())
    }

    #[test]
    fn says_which_database_and_tables_an_upstream_error_is_of() {
        let error = ProviderError::of(ErrorKind::Upstream, "postgres said: division by zero");
        let tables = ["public.items".to_owned(), "public.orders".to_owned()];
        assert_eq!(
            said(of_database("pg", &tables, error.context("while reading"))),
            (ErrorKind::Upstream, "pg (public.items, public.orders): postgres said: division by zero".to_owned())
        );
        let error = ProviderError::of(ErrorKind::Upstream, "postgres said: no");
        assert_eq!(said(of_database("pg", &[], error)), (ErrorKind::Upstream, "pg: postgres said: no".to_owned()));
    }

    #[test]
    fn says_which_database_is_down() {
        let error = ProviderError::of(ErrorKind::Down, "it cannot be reached");
        assert_eq!(
            said(of_database("pg", &["public.items".to_owned()], error)),
            (ErrorKind::Unavailable, "\"pg\" is unavailable: it cannot be reached".to_owned())
        );
    }
}
