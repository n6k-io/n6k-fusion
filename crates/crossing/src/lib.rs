//! The n6k wire: what a client sends, given to a `Core` as plans, and the rows sent back.

pub mod connection;
pub mod error;
pub mod event;
pub mod idle;
mod rpc;
pub mod run;
pub mod served;
pub mod sql;
mod statement;
pub mod stream;

pub use n6k_fusion_protocol::{extension, frame};
pub use stream::QueuedFrame;
