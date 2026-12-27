//! SQL from the host, planned by DataFusion into the Substrait a client sends, and run as a client of a given context
//! would run it.

mod arithmetic;
mod functions;
mod joins;
mod local;
mod metadata;
mod names;
mod plan;
mod text;
mod unnested;
mod using;

pub use local::{Local, Ran, Rows, Script};
pub use plan::Planner;
