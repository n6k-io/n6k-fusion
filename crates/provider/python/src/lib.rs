//! Databases whose tables, writes and RPCs are Python functions.

mod callbacks;
#[cfg(test)]
mod contract;
mod convert;
mod function;
mod scan;

pub use callbacks::{PyFunctionDatabase, scan_database};
