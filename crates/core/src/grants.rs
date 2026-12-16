//! Grants: which tables and verbs a database exposes, and which rows each verb reaches.
//! Filters are SQL expressions written by the server's owner, never by a client.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::prelude::SessionContext;

use crate::context::Context;
use crate::database::{Commits, Database, Grant, Rpc, TableInfo};
use crate::transaction::Transaction;
use crate::write::{Output, Plan};

const VERBS: &[&str] = &["select", "insert", "update", "delete"];

/// Rows a verb reaches: all of them, or those the filter keeps. A filter naming `$name` holds
/// placeholders until `bound` to a connection's context.
#[derive(Clone)]
enum Rows {
    All,
    Where {
        sql: String,
        expr: Expr,
        schema: Arc<DFSchema>,
        bound: bool,
    },
}

impl Rows {
    fn new(ctx: &SessionContext, table: &TableInfo, sql: Option<String>) -> Result<Self, String> {
        let Some(sql) = sql else {
            return Ok(Self::All);
        };
        let explain = |e: DataFusionError| format!("filter {sql:?}: {e}");
        let schema = Arc::new(DFSchema::try_from(table.arrow_schema.as_ref().clone()).map_err(explain)?);
        let expr = ctx.parse_sql_expr(&sql, &schema).map_err(explain)?;
        let bound = !has_placeholders(&expr);
        if bound {
            ctx.create_physical_expr(expr.clone(), &schema).map_err(explain)?;
        }
        Ok(Self::Where { sql, expr, schema, bound })
    }

    fn is_bound(&self) -> bool {
        !matches!(self, Self::Where { bound: false, .. })
    }

    /// With each `$name` bound to `context`.
    fn bound(&self, ctx: &SessionContext, context: &Context) -> Result<Self, String> {
        let Self::Where { sql, expr, schema, bound: false } = self else {
            return Ok(self.clone());
        };
        let explain = |e: DataFusionError| format!("filter {sql:?}: {e}");
        let expr = bind(expr, context).map_err(explain)?;
        ctx.create_physical_expr(expr.clone(), schema).map_err(explain)?;
        Ok(Self::Where { sql: sql.clone(), expr, schema: Arc::clone(schema), bound: true })
    }

    fn grant(&self) -> Grant {
        match self {
            Self::All => Grant::All,
            Self::Where { expr, .. } => Grant::Where(expr.clone()),
        }
    }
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

/// Which clients a database is there for: a condition on the context alone.
pub struct Include {
    sql: String,
    expr: Expr,
}

impl Include {
    pub fn new(sql: &str) -> Result<Self, String> {
        let explain = |e: DataFusionError| format!("include {sql:?}: {e}");
        let expr = SessionContext::new().parse_sql_expr(sql, &DFSchema::empty()).map_err(explain)?;
        let include = Self { sql: sql.to_owned(), expr };
        if !has_placeholders(&include.expr) {
            include.evaluate(&Context::default()).map_err(explain)?;
        }
        Ok(include)
    }

    /// Not for a client whose context lacks a name, or has a value the condition fails on.
    pub fn allows(&self, context: &Context) -> bool {
        self.evaluate(context).unwrap_or(false)
    }

    fn evaluate(&self, context: &Context) -> Result<bool, DataFusionError> {
        let nothing = DFSchema::empty();
        let check = SessionContext::new().create_physical_expr(bind(&self.expr, context)?, &nothing)?;
        let one = RecordBatchOptions::new().with_row_count(Some(1));
        let row = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), Vec::new(), &one)?;
        match ScalarValue::try_from_array(&check.evaluate(&row)?.into_array(1)?, 0)? {
            ScalarValue::Boolean(holds) => Ok(holds.unwrap_or(false)),
            other => Err(DataFusionError::Plan(format!("{} is {}, not a condition", self.sql, other.data_type()))),
        }
    }
}

/// One grant as configured: `filter` is of the rows the verb reaches, and `check` of what those it writes must be;
/// `None` for every row. An `insert` has only a check, and `select` and `delete` only a filter: theirs are the same.
pub struct GrantSpec {
    pub schema: String,
    pub table: String,
    pub verb: String,
    pub filter: Option<String>,
    pub check: Option<String>,
}

impl GrantSpec {
    /// Of which `filter` is the check too.
    pub fn new(schema: &str, table: &str, verb: &str, filter: Option<&str>) -> Self {
        let filter = filter.map(str::to_owned);
        Self { schema: schema.to_owned(), table: table.to_owned(), verb: verb.to_owned(), check: filter.clone(), filter }
    }
}

#[derive(Clone)]
struct Granted {
    filter: Rows,
    check: Rows,
}

/// A database seen through grants: only granted tables, only granted verbs, only reachable rows. RPCs are
/// not governed: every client can call them all.
pub struct Governed {
    inner: Arc<dyn Database>,
    grants: HashMap<(String, String), HashMap<&'static str, Granted>>,
}

impl Governed {
    fn granted(&self, schema: &str, table: &str, verb: &str) -> Option<&Granted> {
        self.grants.get(&(schema.to_owned(), table.to_owned()))?.get(verb)
    }

    pub fn new(inner: Arc<dyn Database>, specs: Vec<GrantSpec>) -> Result<Self, String> {
        let ctx = SessionContext::new();
        let mut grants: HashMap<(String, String), HashMap<&'static str, Granted>> = HashMap::new();
        for spec in specs {
            let name = format!("{}.{}", spec.schema, spec.table);
            let verb = *VERBS
                .iter()
                .find(|v| **v == spec.verb)
                .ok_or_else(|| format!("{name}: {:?} is not one of {VERBS:?}", spec.verb))?;
            let table = inner
                .table(&spec.schema, &spec.table)
                .ok_or_else(|| format!("{name}: no such table to grant"))?;
            let reads = |sql: Option<String>| Rows::new(&ctx, &table, sql).map_err(|e| format!("{name}: {verb} {e}"));
            let granted = Granted { filter: reads(spec.filter)?, check: reads(spec.check)? };
            grants.entry((spec.schema, spec.table)).or_default().insert(verb, granted);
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
        let mut all = self.grants.values().flat_map(HashMap::values);
        if all.all(|granted| granted.filter.is_bound() && granted.check.is_bound()) {
            return Ok(None);
        }
        let ctx = SessionContext::new();
        let mut grants = HashMap::new();
        for ((schema, table), verbs) in &self.grants {
            let mut bound_verbs = HashMap::new();
            for (verb, granted) in verbs {
                let bound = |rows: &Rows| {
                    rows.bound(&ctx, context).map_err(|e| format!("{schema}.{table}: {verb} {e}"))
                };
                let granted = Granted { filter: bound(&granted.filter)?, check: bound(&granted.check)? };
                bound_verbs.insert(*verb, granted);
            }
            grants.insert((schema.clone(), table.clone()), bound_verbs);
        }
        Ok(Some(Self {
            inner: Arc::clone(&self.inner),
            grants,
        }))
    }
}

#[async_trait]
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

    fn can_run(&self, read: &LogicalPlan) -> bool {
        self.inner.can_run(read)
    }

    fn commits(&self) -> Commits {
        self.inner.commits()
    }

    async fn begin(&self, single_read: bool) -> Result<Arc<dyn Transaction>, DataFusionError> {
        self.inner.begin(single_read).await
    }

    async fn execute(&self, transaction: Arc<dyn Transaction>, plan: Plan) -> Result<Output, DataFusionError> {
        self.inner.execute(transaction, plan).await
    }

    fn grant(&self, schema: &str, table: &str, verb: &str) -> Grant {
        self.granted(schema, table, verb).map_or(Grant::No, |granted| granted.filter.grant())
    }

    fn check(&self, schema: &str, table: &str, verb: &str) -> Grant {
        self.granted(schema, table, verb).map_or(Grant::No, |granted| granted.check.grant())
    }

    fn rpcs(&self) -> Vec<(String, String, Arc<Rpc>)> {
        self.inner.rpcs()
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
