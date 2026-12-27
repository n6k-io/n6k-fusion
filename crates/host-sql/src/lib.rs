//! SQL from the host, planned by DataFusion into the Substrait a client sends, and run as a client of a given context
//! would run it.

mod functions;
mod joins;
mod local;
mod metadata;
mod plan;
mod text;

pub use local::{Local, Ran, Rows, Script};
pub use plan::Planner;
