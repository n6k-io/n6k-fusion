//! DataFusion's errors from ours, and ours from DataFusion's.

use datafusion::arrow::error::ArrowError;
use datafusion::error::DataFusionError;
use n6k_fusion_common::types::{ColumnError, TypeError};
pub use n6k_fusion_protocol::provider::{Error, ErrorKind};

pub fn of(kind: ErrorKind, message: impl Into<String>) -> DataFusionError {
    external(Error::new(kind, message))
}

/// `error`, for `said` to find again.
pub fn external(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

/// `error` for a client.
pub fn said(error: DataFusionError) -> Error {
    let source = match error.find_root() {
        DataFusionError::External(source) => source,
        DataFusionError::ResourcesExhausted(said) => {
            return Error::new(ErrorKind::Exhausted, said);
        }
        DataFusionError::Plan(said) | DataFusionError::NotImplemented(said) => {
            return Error::not_implemented(format!("n6k-fusion cannot run this query: {said}"));
        }
        DataFusionError::Internal(said) => {
            log::error!(target: "n6k_fusion", "a query failed on what is a bug: {said}");
            return Error::new(ErrorKind::Internal, "n6k-fusion failed on this query: its log says why");
        }
        DataFusionError::Execution(said) => return Error::invalid(said.clone()),
        DataFusionError::ArrowError(error, _) => {
            let kind = match **error {
                ArrowError::CastError(_) => ErrorKind::Conversion,
                ArrowError::DivideByZero | ArrowError::ArithmeticOverflow(_) => ErrorKind::OutOfRange,
                _ => ErrorKind::Invalid,
            };
            return Error::new(kind, error.to_string());
        }
        _ => return Error::invalid(error.to_string()),
    };
    if let Some(error) = source.downcast_ref::<Error>() {
        return error.clone();
    }
    let kind = match source.downcast_ref::<TypeError>() {
        Some(TypeError::NoConversion { .. }) => ErrorKind::Conversion,
        Some(TypeError::Unsupported(_) | TypeError::NoConstant(_)) => ErrorKind::NotImplemented,
        _ if source.is::<ColumnError>() => ErrorKind::NotImplemented,
        _ => ErrorKind::Other,
    };
    Error::new(kind, source.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn told(error: DataFusionError) -> (ErrorKind, String) {
        let Error { kind, message } = said(error);
        (kind, message)
    }

    #[test]
    fn finds_what_a_provider_said() {
        let error = of(ErrorKind::Upstream, "no").context("while scanning");
        assert_eq!(told(error), (ErrorKind::Upstream, "no".to_owned()));
    }

    #[test]
    fn says_whose_they_are_and_not_datafusion_s_words() {
        let (kind, said) = told(DataFusionError::Plan("unsupported join type LeftSingle".to_owned()));
        assert_eq!(kind, ErrorKind::NotImplemented);
        assert_eq!(said, "n6k-fusion cannot run this query: unsupported join type LeftSingle");

        let (kind, said) = told(DataFusionError::Internal("Physical input schema should be the same".to_owned()));
        assert_eq!(kind, ErrorKind::Internal);
        assert!(!said.contains("Physical input schema") && said.contains("n6k-fusion"), "{said}");

        let (kind, said) = told(DataFusionError::Execution("Cast error: 'x' is not an integer".to_owned()));
        assert_eq!((kind, said.as_str()), (ErrorKind::Invalid, "Cast error: 'x' is not an integer"));

        let (kind, said) = told(DataFusionError::ArrowError(Box::new(ArrowError::DivideByZero), None));
        assert_eq!((kind, said.as_str()), (ErrorKind::OutOfRange, "Divide by zero error"));

        let cast = ArrowError::CastError("Can't cast value 1099511627776 to type Int32".to_owned());
        let (kind, said) = told(DataFusionError::ArrowError(Box::new(cast), None));
        assert_eq!(kind, ErrorKind::Conversion);
        assert_eq!(said, "Cast error: Can't cast value 1099511627776 to type Int32");
    }

    #[test]
    fn a_constant_that_does_not_convert() {
        let error = external(TypeError::no_conversion("abc", "BIGINT".parse().unwrap())).context("while reading");
        assert_eq!(told(error), (ErrorKind::Conversion, "could not convert 'abc' to BIGINT".to_owned()));
    }
}
