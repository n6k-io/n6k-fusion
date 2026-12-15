//! Grants: which tables and verbs a database exposes, and which rows each verb reaches.
//! Filters are SQL expressions written by the server's owner, never by a client.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, BooleanArray};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::catalog::view::ViewTable;
use datafusion::common::{DFSchema, TableReference};
use datafusion::datasource::provider_as_source;
use datafusion::logical_expr::{Expr, LogicalPlanBuilder};
use datafusion::physical_plan::PhysicalExpr;
use datafusion::prelude::SessionContext;

use crate::database::{Database, Deleter, Inserter, Rpc, TableInfo, Updater};

const VERBS: &[&str] = &["select", "insert", "update", "delete"];

/// Rows a verb reaches: all of them, or those the filter keeps.
#[derive(Clone)]
pub enum Rows {
    All,
    Where { sql: String, expr: Expr, check: Arc<dyn PhysicalExpr> },
}

/// One grant as configured: `filter` is `None` for every row.
pub struct GrantSpec {
    pub schema: String,
    pub table: String,
    pub verb: String,
    pub filter: Option<String>,
}

/// A database seen through grants: only granted tables, only granted verbs, only reachable rows.
pub struct Governed {
    inner: Arc<dyn Database>,
    grants: HashMap<(String, String), HashMap<&'static str, Rows>>,
}

impl Governed {
    pub fn new(inner: Arc<dyn Database>, specs: Vec<GrantSpec>) -> Result<Self, String> {
        let ctx = SessionContext::new();
        let mut grants: HashMap<(String, String), HashMap<&'static str, Rows>> = HashMap::new();
        for spec in specs {
            let name = format!("{}.{}", spec.schema, spec.table);
            let verb = *VERBS
                .iter()
                .find(|v| **v == spec.verb)
                .ok_or_else(|| format!("{name}: {:?} is not one of {VERBS:?}", spec.verb))?;
            let table = inner
                .table(&spec.schema, &spec.table)
                .ok_or_else(|| format!("{name}: no such table to grant"))?;
            let rows = match spec.filter {
                None => Rows::All,
                Some(sql) => {
                    let df_schema = DFSchema::try_from(table.arrow_schema.as_ref().clone())
                        .map_err(|e| format!("{name}: {e}"))?;
                    let expr = ctx
                        .parse_sql_expr(&sql, &df_schema)
                        .map_err(|e| format!("{name}: {verb} filter {sql:?}: {e}"))?;
                    let check = ctx
                        .create_physical_expr(expr.clone(), &df_schema)
                        .map_err(|e| format!("{name}: {verb} filter {sql:?}: {e}"))?;
                    Rows::Where { sql, expr, check }
                }
            };
            grants.entry((spec.schema, spec.table)).or_default().insert(verb, rows);
        }
        Ok(Self { inner, grants })
    }

    fn rows(&self, schema: &str, table: &str, verb: &str) -> Option<&Rows> {
        self.grants.get(&(schema.to_owned(), table.to_owned()))?.get(verb)
    }
}

impl Database for Governed {
    fn tables(&self) -> Vec<TableInfo> {
        self.inner
            .tables()
            .into_iter()
            .filter_map(|mut table| {
                let granted = self.grants.get(&(table.schema.clone(), table.name.clone()))?;
                table.verbs.retain(|v| granted.contains_key(v));
                Some(table)
            })
            .collect()
    }

    fn table_provider(&self, schema: &str, table: &str) -> Option<Arc<dyn TableProvider>> {
        let inner = self.inner.table_provider(schema, table)?;
        match self.rows(schema, table, "select")? {
            Rows::All => Some(inner),
            Rows::Where { expr, .. } => {
                let plan = LogicalPlanBuilder::scan(TableReference::partial(schema, table), provider_as_source(inner), None)
                    .and_then(|b| b.filter(expr.clone()))
                    .and_then(|b| b.build())
                    .ok()?;
                Some(Arc::new(ViewTable::new(plan, None)))
            }
        }
    }

    fn rpcs(&self) -> Vec<(String, String, Arc<Rpc>)> {
        self.inner.rpcs()
    }

    fn inserter(&self, schema: &str, table: &str) -> Option<Arc<dyn Inserter>> {
        self.rows(schema, table, "insert")?;
        self.inner.inserter(schema, table)
    }

    fn updater(&self, schema: &str, table: &str) -> Option<Arc<dyn Updater>> {
        self.rows(schema, table, "update")?;
        self.inner.updater(schema, table)
    }

    fn deleter(&self, schema: &str, table: &str) -> Option<Arc<dyn Deleter>> {
        self.rows(schema, table, "delete")?;
        self.inner.deleter(schema, table)
    }

    fn write_filter(&self, schema: &str, table: &str, verb: &str) -> Option<Expr> {
        match self.rows(schema, table, verb)? {
            Rows::All => None,
            Rows::Where { expr, .. } => Some(expr.clone()),
        }
    }

    fn check_write(&self, schema: &str, table: &str, verb: &str, batches: &[RecordBatch]) -> Result<(), String> {
        let Some(Rows::Where { sql, check, .. }) = self.rows(schema, table, verb) else {
            return Ok(());
        };
        for batch in batches {
            let kept = check
                .evaluate(batch)
                .and_then(|v| v.into_array(batch.num_rows()))
                .map_err(|e| e.to_string())?;
            let kept = kept.as_any().downcast_ref::<BooleanArray>().ok_or("the insert policy is not a predicate")?;
            if kept.true_count() != kept.len() {
                return Err(format!("a row breaks the {verb} policy on {schema}.{table} ({sql})"));
            }
        }
        Ok(())
    }

    fn has_function(&self, name: &str, args: &[String]) -> bool {
        self.inner.has_function(name, args)
    }

    fn sends_sql(&self) -> bool {
        self.inner.sends_sql()
    }

    fn table(&self, schema: &str, name: &str) -> Option<TableInfo> {
        self.tables().into_iter().find(|t| t.schema == schema && t.name == name)
    }
}
