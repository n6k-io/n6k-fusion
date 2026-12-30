//! SQL from the host, planned by DataFusion into the Substrait a client sends, and run as a client of a given context
//! would run it.

mod arithmetic;
mod functions;
mod joins;
mod local;
mod metadata;
mod names;
mod plan;
mod spelling;
mod syntax;
mod text;
mod unnested;
mod using;
mod writer;

pub use local::{Local, Ran, Rows, Script};
pub use plan::Planner;
