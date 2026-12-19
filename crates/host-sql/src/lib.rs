//! SQL from the host, planned by DataFusion and run as a client of a given context would run it.

mod local;
mod plan;

pub use local::{Local, Ran, Script};
