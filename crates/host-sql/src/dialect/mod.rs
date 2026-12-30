//! Each dialect of SQL: what makes Substrait of its statements.

mod datafusion;
mod duckdb;

use ::datafusion::sql::parser::Statement;
use async_trait::async_trait;
use n6k_fusion_core::Core;
use n6k_fusion_serving::error::LinkError;
use n6k_fusion_serving::sql::{Planned, Sql, SqlDialect};

use crate::parse;
use crate::tables::Tables;

/// The statements of `sql`, to be planned in the same dialect.
pub fn statements(sql: &str, dialect: SqlDialect) -> Result<Vec<Statement>, LinkError> {
    let rules = match dialect {
        SqlDialect::DuckDb => &duckdb::RULES,
        SqlDialect::DataFusion => &datafusion::RULES,
    };
    parse::statements(sql, rules.parser)
}

/// Also the tables it names, as `catalog.schema.name`.
pub async fn plan(
    statement: Statement,
    dialect: SqlDialect,
    over: Tables<'_>,
) -> Result<(Planned, Vec<String>), LinkError> {
    match dialect {
        SqlDialect::DuckDb => duckdb::plan(statement, over).await,
        SqlDialect::DataFusion => datafusion::plan(statement, over).await,
    }
}

/// Plans the SQL clients send.
pub struct Planner;

#[async_trait]
impl Sql for Planner {
    async fn plan(
        &self,
        sql: &str,
        dialect: SqlDialect,
        core: &Core,
        gone: &[(String, String)],
        default: Option<&str>,
    ) -> Result<(Planned, Vec<String>), LinkError> {
        let mut statements = statements(sql, dialect)?;
        match (statements.pop(), statements.is_empty()) {
            (Some(statement), true) => plan(statement, dialect, Tables::new(core, gone, default)).await,
            (None, _) => Err(LinkError::invalid_input("there is no statement")),
            _ => Err(LinkError::invalid_input("this is more than one statement: send one statement at a time")),
        }
    }
}
