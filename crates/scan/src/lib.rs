//! Runs a Substrait plan over tables that are only scanned, under grants, with DataFusion. `Scanned` makes a provider
//! of a `Source`.

mod align;
mod as_duckdb;
pub mod calls;
mod changes;
mod checked;
mod error;
mod fence;
pub mod grants;
pub mod hint;
mod like;
pub mod memory;
mod own;
mod pause;
mod reader;
mod scanned;
mod security;
mod series;
mod single;
mod table;
mod types;
mod unnest;
mod unsupported;
mod windows;
mod write;

pub use checked::quotient;
pub use datafusion::logical_expr::Expr;
pub use memory::runtime;
pub use own::{AsOf, Does, Own, Sample};
pub use scanned::{
    Answer, Deleter, Inserter, Merger, Rpc, RpcFunction, Scanned, ScannedRows, Source, SourceTable, Updater,
    can_have_row_ids, run, state, supports,
};
pub use series::Series;
pub use table::RowIds;
pub use unnest::unnest;
pub use write::Rows;
