//! DataFusion's own SQL, but for `/`, `//` and `^`, which are DuckDB's.

use datafusion::common::config::Dialect;
use datafusion::sql::parser::Statement;
use n6k_fusion_serving::error::LinkError;
use n6k_fusion_serving::sql::Planned;

use crate::plan::{Rules, find};
use crate::tables::Tables;

pub const RULES: Rules = Rules { parser: Dialect::Generic, nulls_last: false, unserved: |_| None };

pub async fn plan(mut statement: Statement, over: Tables<'_>) -> Result<(Planned, Vec<String>), LinkError> {
    find(&mut statement, over, &RULES)?.plan(statement).await
}
