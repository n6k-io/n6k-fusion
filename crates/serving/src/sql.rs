//! What reads SQL, and what it makes of a statement.

use std::str::FromStr;
use std::sync::Arc;

use arrow::datatypes::{Schema, SchemaRef};
use async_trait::async_trait;
use n6k_fusion_common::wire::plan::Work;
use n6k_fusion_core::{Core, Lent};
use n6k_fusion_protocol::substrait::proto::{Plan, plan_rel};

use crate::error::LinkError;

pub struct Planned {
    pub work: Work,
    /// Rows it reads among others, which are to live until it has.
    pub lent: Vec<Lent>,
}

/// Whose SQL a statement is: its syntax, and what it means by it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SqlDialect {
    #[default]
    DuckDb,
    DataFusion,
}

impl FromStr for SqlDialect {
    type Err = LinkError;

    fn from_str(name: &str) -> Result<Self, LinkError> {
        match name {
            "duckdb" => Ok(Self::DuckDb),
            "datafusion" => Ok(Self::DataFusion),
            _ => Err(LinkError::invalid_input(format!("the SQL dialect {name:?} is not duckdb or datafusion"))),
        }
    }
}

/// Reads SQL.
#[async_trait]
pub trait Sql: Send + Sync {
    /// The one statement `sql` is, over the tables of `core`. `gone` are the catalogs
    /// that cannot be used, and why, and `default` is that of a name without one, if there is one.
    async fn plan(
        &self,
        sql: &str,
        dialect: SqlDialect,
        core: &Core,
        gone: &[(String, String)],
        default: Option<&str>,
    ) -> Result<Planned, LinkError>;
}

/// What a plan's columns are called.
pub fn names_of(plan: &Plan) -> Vec<String> {
    match plan.relations.first().and_then(|of| of.rel_type.as_ref()) {
        Some(plan_rel::RelType::Root(root)) => root.names.clone(),
        _ => Vec::new(),
    }
}

/// `schema`, its columns called `names` where there are as many.
pub fn called(schema: &SchemaRef, names: &[String]) -> SchemaRef {
    if names.len() != schema.fields().len() {
        return Arc::clone(schema);
    }
    let fields = schema.fields().iter().zip(names).map(|(field, name)| field.as_ref().clone().with_name(name));
    Arc::new(Schema::new_with_metadata(fields.collect::<Vec<_>>(), schema.metadata().clone()))
}
