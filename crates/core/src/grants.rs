//! Grants: which tables and verbs a database exposes, and which rows each verb reaches.
//! Filters are SQL expressions written by the server's owner, never by a client.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use datafusion::arrow::array::{Array, BooleanArray};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::DFSchema;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::PhysicalExpr;
use datafusion::prelude::SessionContext;

use crate::context::Context;
use crate::database::{Database, Deleter, DirectWriter, Inserter, Rpc, TableInfo, Updater};
use crate::transaction::Transactions;
use crate::visible::Visible;

const VERBS: &[&str] = &["select", "insert", "update", "delete"];

/// Rows a verb reaches: all of them, or those the filter keeps. A filter naming `$name` holds
/// placeholders until bound to a connection's context; `check` is then built.
#[derive(Clone)]
pub enum Rows {
    All,
    Where {
        sql: String,
        expr: Expr,
        schema: Arc<DFSchema>,
        check: Option<Arc<dyn PhysicalExpr>>,
    },
}

fn has_placeholders(expr: &Expr) -> bool {
    expr.exists(|e| Ok(matches!(e, Expr::Placeholder(_)))).unwrap_or(true)
}

/// `expr` with each `$name` replaced by the context's value for `name`, as a literal of the
/// placeholder's type: a value, never SQL text.
fn bind(expr: &Expr, context: &Context) -> Result<Expr, DataFusionError> {
    expr.clone()
        .transform(|e| {
            let Expr::Placeholder(placeholder) = e else {
                return Ok(Transformed::no(e));
            };
            let name = placeholder.id.trim_start_matches('$');
            let value = context
                .get(name)
                .ok_or_else(|| DataFusionError::Plan(format!("the connection's context has no {name:?}")))?;
            let value = match &placeholder.field {
                Some(field) => value.cast_to(field.data_type())?,
                None => value.clone(),
            };
            Ok(Transformed::yes(Expr::Literal(value, None)))
        })
        .map(|t| t.data)
}

/// One grant as configured: `filter` is `None` for every row.
pub struct GrantSpec {
    pub schema: String,
    pub table: String,
    pub verb: String,
    pub filter: Option<String>,
}

/// A database seen through grants: only granted tables, only granted verbs, only reachable rows. RPCs are
/// not governed: every client can call them all.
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
                    let schema = Arc::new(
                        DFSchema::try_from(table.arrow_schema.as_ref().clone())
                            .map_err(|e| format!("{name}: {e}"))?,
                    );
                    let expr = ctx
                        .parse_sql_expr(&sql, &schema)
                        .map_err(|e| format!("{name}: {verb} filter {sql:?}: {e}"))?;
                    let check = if has_placeholders(&expr) {
                        None
                    } else {
                        Some(
                            ctx.create_physical_expr(expr.clone(), &schema)
                                .map_err(|e| format!("{name}: {verb} filter {sql:?}: {e}"))?,
                        )
                    };
                    Rows::Where {
                        sql,
                        expr,
                        schema,
                        check,
                    }
                }
            };
            grants.entry((spec.schema, spec.table)).or_default().insert(verb, rows);
        }
        Ok(Self { inner, grants })
    }

    /// As `new`, but without the tables whose grants do not fit them, and why each does not. Granted tables
    /// that `inner` does not have are left out without a reason: reporting them is up to the caller.
    pub fn of_those_that_fit(inner: &Arc<dyn Database>, specs: Vec<GrantSpec>) -> (Self, Vec<String>) {
        let mut by_table: BTreeMap<(String, String), Vec<GrantSpec>> = BTreeMap::new();
        for spec in specs.into_iter().filter(|s| inner.table(&s.schema, &s.table).is_some()) {
            by_table.entry((spec.schema.clone(), spec.table.clone())).or_default().push(spec);
        }
        let mut fitting = Self { inner: Arc::clone(inner), grants: HashMap::new() };
        let mut problems = Vec::new();
        for specs in by_table.into_values() {
            match Self::new(Arc::clone(inner), specs) {
                Ok(governed) => fitting.grants.extend(governed.grants),
                Err(problem) => problems.push(problem),
            }
        }
        (fitting, problems)
    }

    /// These grants with every `$name` bound to `context`; `None` when no filter names one.
    fn bound(&self, context: &Context) -> Result<Option<Self>, String> {
        let unbound = self
            .grants
            .values()
            .flat_map(HashMap::values)
            .any(|rows| matches!(rows, Rows::Where { check: None, .. }));
        if !unbound {
            return Ok(None);
        }
        let ctx = SessionContext::new();
        let mut grants = HashMap::new();
        for ((schema, table), verbs) in &self.grants {
            let mut bound_verbs = HashMap::new();
            for (verb, rows) in verbs {
                let rows = match rows {
                    Rows::Where {
                        sql,
                        expr,
                        schema: df_schema,
                        check: None,
                    } => {
                        let explain = |e: DataFusionError| format!("{schema}.{table}: {verb} filter {sql:?}: {e}");
                        let expr = bind(expr, context).map_err(explain)?;
                        let check = ctx.create_physical_expr(expr.clone(), df_schema).map_err(explain)?;
                        Rows::Where {
                            sql: sql.clone(),
                            expr,
                            schema: Arc::clone(df_schema),
                            check: Some(check),
                        }
                    }
                    other => other.clone(),
                };
                bound_verbs.insert(*verb, rows);
            }
            grants.insert((schema.clone(), table.clone()), bound_verbs);
        }
        Ok(Some(Self {
            inner: Arc::clone(&self.inner),
            grants,
        }))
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

    fn table_provider(
        &self,
        schema: &str,
        table: &str,
        transactions: Option<&Transactions>,
    ) -> Option<Arc<dyn TableProvider>> {
        match self.rows(schema, table, "select")? {
            Rows::All => self.inner.table_provider(schema, table, transactions),
            Rows::Where { expr, .. } => {
                if let Some(visible) = self.inner.visible_provider(schema, table, transactions, expr) {
                    return Some(visible);
                }
                let inner = self.inner.table_provider(schema, table, transactions)?;
                Some(Arc::new(Visible::new(inner, expr).ok()?))
            }
        }
    }

    fn transactional(&self) -> bool {
        self.inner.transactional()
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

    fn direct_writer(&self, schema: &str, table: &str, verb: &str) -> Option<Arc<dyn DirectWriter>> {
        self.rows(schema, table, verb)?;
        // An UPDATE or DELETE tells which rows its condition holds for.
        if verb != "insert" {
            self.rows(schema, table, "select")?;
        }
        self.inner.direct_writer(schema, table, verb)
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
        let check = check
            .as_ref()
            .ok_or_else(|| format!("the {verb} policy on {schema}.{table} needs the connection's context"))?;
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

    fn bind(&self, context: &Context) -> Result<Option<Arc<dyn Database>>, String> {
        Ok(self.bound(context)?.map(|bound| Arc::new(bound) as Arc<dyn Database>))
    }

    fn table(&self, schema: &str, name: &str) -> Option<TableInfo> {
        self.tables().into_iter().find(|t| t.schema == schema && t.name == name)
    }
}
