//! What went wrong, as a client is told it.

use datafusion::error::DataFusionError;
use n6k_fusion_serving::error::LinkError;

pub fn failed(error: DataFusionError) -> LinkError {
    match error.find_root() {
        // Without the plan it may quote.
        DataFusionError::NotImplemented(why) => {
            LinkError::not_implemented(why.split_once(" { ").map_or(&**why, |(what, _)| what))
        }
        DataFusionError::Internal(_) => LinkError::bug(error.strip_backtrace()),
        _ => LinkError::invalid_input(error.strip_backtrace()),
    }
}

pub fn wrong(error: impl ToString) -> LinkError {
    LinkError::invalid_input(error.to_string())
}
