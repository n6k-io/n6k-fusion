//! Grants: which tables, RPCs and verbs a database exposes, and which rows each verb reaches.
//! Filters are SQL expressions written by the server's owner, never by a client.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{self, Value, visit_expressions, visit_expressions_mut};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;

use crate::align::aligned_expr;
use crate::context::Context;
use crate::database::{Commits, Database, Grant, Problems, Rpc, TableInfo, Unbound, Unservable};
use crate::transaction::Transaction;
use crate::types::Type;
use crate::unsupported;
use crate::write::{Output, Plan};

const VERBS: &[&str] = &["select", "insert", "update", "delete"];
/// Of an RPC.
const CALL: &str = "call";

/// Rows a verb reaches: all of them, or those the filter keeps. A filter naming `$name` holds
/// placeholders until `bound` to a connection's context.
#[derive(Clone)]
enum Rows {
    All,
    Where { sql: String, expr: Expr, schema: Arc<DFSchema>, bound: bool },
}

impl Rows {
    fn sql(&self) -> Option<String> {
        match self {
            Self::All => None,
            Self::Where { sql, .. } => Some(sql.clone()),
        }
    }

    fn new(ctx: &SessionContext, table: &TableInfo, sql: Option<String>) -> Result<Self, String> {
        let Some(sql) = sql else {
            return Ok(Self::All);
        };
        let explain = |e: DataFusionError| format!("filter {sql:?}: {e}");
        let schema = Arc::new(DFSchema::try_from(table.columns.arrow().as_ref().clone()).map_err(explain)?);
        let expr = ctx.parse_sql_expr(&sql, &schema).map_err(explain)?;
        unsupported::check_expr(&expr, &schema).map_err(explain)?;
        if has_placeholders(&expr) {
            return Ok(Self::Where { sql, expr, schema, bound: false });
        }
        let expr = checked(ctx, expr, &schema).map_err(explain)?;
        Ok(Self::Where { sql, expr, schema, bound: true })
    }

    fn is_bound(&self) -> bool {
        !matches!(self, Self::Where { bound: false, .. })
    }

    /// With each `$name` bound to `context`. The client is not told the filter.
    fn bound(&self, ctx: &SessionContext, context: &Context) -> Result<Self, Unbound> {
        let Self::Where { sql, expr, schema, bound: false } = self else {
            return Ok(self.clone());
        };
        if let Some(name) = missing(expr, context).into_iter().next() {
            return Err(Unbound { told: needs(&name), logged: format!("filter {sql:?}: {}", lacks(&name)) });
        }
        let expr = bind(expr, context).and_then(|expr| checked(ctx, expr, schema)).map_err(|e| Unbound {
            told: "does not fit the connection's context".to_owned(),
            logged: format!("filter {sql:?}: {e}"),
        })?;
        Ok(Self::Where { sql: sql.clone(), expr, schema: Arc::clone(schema), bound: true })
    }

    fn grant(&self) -> Grant {
        match self {
            Self::All => Grant::All,
            Self::Where { expr, .. } => Grant::Where(expr.clone()),
        }
    }
}

/// `expr` as it is to run, if it can.
fn checked(ctx: &SessionContext, expr: Expr, schema: &DFSchema) -> Result<Expr, DataFusionError> {
    let expr = aligned_expr(expr, schema)?.data;
    ctx.create_physical_expr(expr.clone(), schema)?;
    Ok(expr)
}

fn has_placeholders(expr: &Expr) -> bool {
    expr.exists(|e| Ok(matches!(e, Expr::Placeholder(_)))).unwrap_or(true)
}

/// The names of the `$name`s in `sql`, a filter, as `Rows` would read them from the context; without its table.
pub fn named(sql: &str) -> Result<BTreeSet<String>, String> {
    let parsed = Parser::new(&GenericDialect {}).try_with_sql(sql).and_then(|mut parser| parser.parse_expr());
    let expr = parsed.map_err(|e| format!("filter {sql:?}: {e}"))?;
    let mut names = BTreeSet::new();
    let _ = visit_expressions(&expr, |e| {
        if let ast::Expr::Value(value) = e
            && let Value::Placeholder(name) = &value.value
        {
            names.insert(name.trim_start_matches('$').to_owned());
        }
        ControlFlow::<()>::Continue(())
    });
    Ok(names)
}

/// `sql`, a filter, with each `$name` that `context` has as a literal of its value, as SQL text; for people to read.
pub fn bound_sql(sql: &str, context: &Context) -> Result<String, String> {
    let parsed = Parser::new(&GenericDialect {}).try_with_sql(sql).and_then(|mut parser| parser.parse_expr());
    let mut expr = parsed.map_err(|e| format!("filter {sql:?}: {e}"))?;
    let _ = visit_expressions_mut(&mut expr, |e| {
        if let ast::Expr::Value(value) = e
            && let Value::Placeholder(name) = &value.value
            && let Some(literal) = context.get(name.trim_start_matches('$')).and_then(literal)
        {
            value.value = literal;
        }
        ControlFlow::<()>::Continue(())
    });
    Ok(expr.to_string())
}

fn literal(value: &ScalarValue) -> Option<Value> {
    Some(match value {
        ScalarValue::Utf8(Some(text)) => Value::SingleQuotedString(text.clone()),
        ScalarValue::Boolean(Some(is)) => Value::Boolean(*is),
        ScalarValue::Int64(Some(n)) => Value::Number(n.to_string(), false),
        ScalarValue::Float64(Some(n)) => Value::Number(n.to_string(), false),
        _ => return None,
    })
}

/// What grants give of one table or RPC: each verb, with the filter of the rows it reaches and the check of those it
/// writes, as written.
pub struct Given {
    pub schema: String,
    pub name: String,
    pub verbs: Vec<(&'static str, Option<String>, Option<String>)>,
}

/// `name` as SQL means it, were it quoted.
fn unquoted(name: &str) -> String {
    match name.strip_prefix('"').and_then(|name| name.strip_suffix('"')) {
        Some(name) => name.replace("\"\"", "\""),
        None => name.to_owned(),
    }
}

fn lacks(name: &str) -> String {
    format!("the connection's context has no {name:?} that is text, a number or a boolean")
}

fn needs(name: &str) -> String {
    format!("needs a {name:?} in the connection's context that is text, a number or a boolean")
}

/// The `$name`s of `expr` that `context` has no value for.
fn missing(expr: &Expr, context: &Context) -> BTreeSet<String> {
    let mut missing = BTreeSet::new();
    let visit = |e: &Expr| {
        if let Expr::Placeholder(placeholder) = e {
            let name = placeholder.id.trim_start_matches('$');
            if !context.contains_key(name) {
                missing.insert(name.to_owned());
            }
        }
        Ok(TreeNodeRecursion::Continue)
    };
    expr.apply(visit).expect("`visit` does not fail");
    missing
}

/// Logging waits for Python's lock, and who has that may wait for one the caller has: it is done on a thread of its own.
pub fn warn_aside(said: String) {
    std::thread::spawn(move || log::warn!(target: "n6k_fusion", "{said}"));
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
            let value = context.get(name).ok_or_else(|| DataFusionError::Plan(lacks(name)))?;
            let value = match &placeholder.field {
                Some(field) if !value.is_null() => {
                    let fitted = Type::try_from(field.as_ref())?.fit(&value.to_array()?)?;
                    ScalarValue::try_from_array(&fitted, 0)?
                }
                Some(field) => ScalarValue::try_new_null(field.data_type())?,
                None => value.clone(),
            };
            Ok(Transformed::yes(Expr::Literal(value, None)))
        })
        .map(|t| t.data)
}

/// Failures an `Include` logs: a client's values can be in them, and so make ever more.
const MOST_LOGGED: usize = 16;

/// Which clients a database is there for: a condition on the context alone.
pub struct Include {
    sql: String,
    expr: Expr,
    logged: Mutex<BTreeSet<String>>,
}

impl Include {
    pub fn new(sql: &str) -> Result<Self, String> {
        let explain = |e: DataFusionError| format!("include {sql:?}: {e}");
        let expr = SessionContext::new().parse_sql_expr(sql, &DFSchema::empty()).map_err(explain)?;
        let include = Self { sql: sql.to_owned(), expr, logged: Mutex::default() };
        if !has_placeholders(&include.expr) {
            include.evaluate(&Context::default()).map_err(explain)?;
        }
        Ok(include)
    }

    /// Not for a client whose context lacks a name, or has a value the condition fails on. Each reason is logged once.
    pub fn allows(&self, context: &Context) -> bool {
        let missing = missing(&self.expr, context);
        if !missing.is_empty() {
            missing.iter().for_each(|name| self.log(lacks(name)));
            return false;
        }
        self.evaluate(context).unwrap_or_else(|error| {
            self.log(error.to_string());
            false
        })
    }

    fn log(&self, why: String) {
        let mut logged = self.logged.lock().expect("logged lock poisoned");
        if logged.len() < MOST_LOGGED && !logged.contains(&why) {
            warn_aside(format!("include {:?} failed for a client, which is not served: {why}", self.sql));
            logged.insert(why);
        }
    }

    fn evaluate(&self, context: &Context) -> Result<bool, DataFusionError> {
        let nothing = DFSchema::empty();
        let expr = aligned_expr(bind(&self.expr, context)?, &nothing)?.data;
        let check = SessionContext::new().create_physical_expr(expr, &nothing)?;
        let one = RecordBatchOptions::new().with_row_count(Some(1));
        let row = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), Vec::new(), &one)?;
        match ScalarValue::try_from_array(&check.evaluate(&row)?.into_array(1)?, 0)? {
            ScalarValue::Boolean(holds) => Ok(holds.unwrap_or(false)),
            other => Err(DataFusionError::Plan(format!("{} is {}, not a condition", self.sql, other.data_type()))),
        }
    }
}

/// What is granted of one table or RPC, or of all that have no entry of their own.
#[derive(Clone)]
pub struct GrantSpec {
    /// `(schema, name)`; `None` for all.
    pub on: Option<(String, String)>,
    /// None of them is an entry too: nothing is granted, whatever all are.
    pub verbs: Vec<VerbSpec>,
}

/// `filter` is of the rows the verb reaches, and `check` of what those it writes must be; `None` for every row. An
/// `insert` has only a check, and `select` and `delete` only a filter: theirs are the same. A `call` has neither.
#[derive(Clone)]
pub struct VerbSpec {
    pub verb: String,
    pub filter: Option<String>,
    pub check: Option<String>,
}

impl GrantSpec {
    /// Of which `filter` is the check too.
    pub fn new(schema: &str, name: &str, verb: &str, filter: Option<&str>) -> Self {
        Self { on: Some((schema.to_owned(), name.to_owned())), ..Self::everything(verb, filter) }
    }

    pub fn everything(verb: &str, filter: Option<&str>) -> Self {
        let filter = filter.map(str::to_owned);
        Self { on: None, verbs: vec![VerbSpec { verb: verb.to_owned(), check: filter.clone(), filter }] }
    }

    pub fn nothing(schema: &str, name: &str) -> Self {
        Self { on: Some((schema.to_owned(), name.to_owned())), verbs: Vec::new() }
    }
}

#[derive(Clone)]
struct Granted {
    filter: Rows,
    check: Rows,
}

type Verbs = HashMap<&'static str, Granted>;

/// A database seen through grants: only granted tables and RPCs, only granted verbs, only reachable rows. `inner` may
/// have grants of its own, which hold too.
pub struct Governed {
    inner: Arc<dyn Database>,
    grants: HashMap<(String, String), Verbs>,
    calls: HashSet<(String, String)>,
    /// Those granted that cannot be served, and what clients know of them, if anything. No verb of theirs is granted.
    broken: Vec<(Unservable, Option<TableInfo>)>,
}

/// The verbs `specs` grant of `table`.
fn granted(ctx: &SessionContext, table: &TableInfo, specs: &[VerbSpec]) -> Result<Verbs, String> {
    let mut verbs = Verbs::new();
    for spec in specs {
        let Some(verb) = VERBS.iter().find(|v| **v == spec.verb) else {
            continue;
        };
        let reads = |sql: &Option<String>| Rows::new(ctx, table, sql.clone()).map_err(|e| format!("{verb} {e}"));
        verbs.insert(verb, Granted { filter: reads(&spec.filter)?, check: reads(&spec.check)? });
    }
    Ok(verbs)
}

fn known(specs: &[VerbSpec]) -> Result<(), String> {
    let mut granted = HashSet::new();
    for VerbSpec { verb, filter, check } in specs {
        if !granted.insert(verb) {
            return Err(format!("{verb} is granted twice"));
        }
        if verb == CALL && (filter.is_some() || check.is_some()) {
            return Err(format!("{CALL} is granted or not: it has no rows to filter"));
        }
        if verb != CALL && !VERBS.contains(&verb.as_str()) {
            return Err(format!("{verb:?} is not {CALL:?} or one of {VERBS:?}"));
        }
    }
    Ok(())
}

impl Governed {
    /// Each table and RPC that some verb of is granted, by name.
    pub fn given(&self) -> Vec<Given> {
        let tables = self.grants.iter().filter(|(_, verbs)| !verbs.is_empty()).map(|((schema, name), verbs)| {
            let mut verbs: Vec<_> =
                verbs.iter().map(|(verb, granted)| (*verb, granted.filter.sql(), granted.check.sql())).collect();
            verbs.sort_by_key(|(verb, ..)| VERBS.iter().position(|known| known == verb));
            Given { schema: schema.clone(), name: name.clone(), verbs }
        });
        let calls = self.calls.iter().map(|(schema, name)| Given {
            schema: schema.clone(),
            name: name.clone(),
            verbs: vec![(CALL, None, None)],
        });
        let mut given: Vec<Given> = tables.chain(calls).collect();
        given.sort_by(|a, b| (&a.schema, &a.name).cmp(&(&b.schema, &b.name)));
        given
    }

    fn granted(&self, schema: &str, table: &str, verb: &str) -> Option<&Granted> {
        self.grants.get(&(schema.to_owned(), table.to_owned()))?.get(verb)
    }

    pub fn new(inner: Arc<dyn Database>, specs: Vec<GrantSpec>) -> Result<Self, String> {
        let refused = Self::refused(&*inner, &specs);
        let (governed, problems) = Self::of_those_that_fit(&inner, specs, None);
        match problems.into_iter().chain(refused).next() {
            Some((name, why)) => Err(format!("{name}: {why}")),
            None => Ok(governed),
        }
    }

    /// The verbs `specs` grant by name that `inner` can never do.
    pub fn refused(inner: &dyn Database, specs: &[GrantSpec]) -> Problems {
        let named = specs.iter().filter_map(|spec| Some((spec.on.as_ref()?, &spec.verbs)));
        let verbs = named.flat_map(|(on, verbs)| verbs.iter().map(move |spec| (on, &spec.verb)));
        let refused = verbs.filter_map(|((schema, name), verb)| {
            let why = inner.refuses(schema, name, verb)?;
            Some((format!("{schema}.{name}"), format!("{verb} cannot be granted: {why}")))
        });
        refused.collect()
    }

    /// As `new`, but without what is not there, and with what is there and cannot be served, or not under its grants, as
    /// `broken`. `before` is what this replaces.
    pub fn of_those_that_fit(
        inner: &Arc<dyn Database>,
        specs: Vec<GrantSpec>,
        before: Option<&dyn Database>,
    ) -> (Self, Problems) {
        let mut all = Vec::new();
        let mut own: BTreeMap<(String, String), Vec<VerbSpec>> = BTreeMap::new();
        for GrantSpec { on, verbs } in specs {
            match on {
                None => all.extend(verbs),
                Some(name) => own.entry(name).or_default().extend(verbs),
            }
        }
        let ctx = SessionContext::new();
        let mut fitting =
            Self { inner: Arc::clone(inner), grants: HashMap::new(), calls: HashSet::new(), broken: Vec::new() };
        let unservable = inner.unservable();
        let mut problems = Problems::new();
        if let Err(why) = known(&all) {
            problems.push(("*".to_owned(), why));
            all.clear();
        }
        let tables: BTreeMap<_, _> =
            inner.tables().into_iter().map(|t| ((t.schema.clone(), t.name.clone()), t)).collect();
        let rpcs: BTreeSet<_> = inner.rpcs().into_iter().map(|(schema, name, _)| (schema, name)).collect();
        let unserved = unservable.iter().map(|of| (of.schema.clone(), of.name.clone()));
        let there = tables.keys().chain(&rpcs).cloned().chain(unserved);
        let names: BTreeSet<(String, String)> = own.keys().cloned().chain(there).collect();
        for name in names {
            let (named, specs) = own.get(&name).map_or((false, &all), |own| (true, own));
            let calls = specs.iter().any(|s| s.verb == CALL);
            let reaches = specs.iter().any(|s| s.verb != CALL);
            let (table, rpc) = (tables.get(&name), rpcs.contains(&name));
            let bad = unservable.iter().filter(|of| of.is(&name.0, &name.1));
            let bad = bad.into_iter().find(|of| if of.is_rpc { calls } else { reaches });
            let fits = known(specs).and_then(|()| {
                if let Some(Unservable { why, .. }) = bad {
                    let hint = if named { "" } else { "; to leave it out of \"*\", grant nothing of it by name" };
                    return Err(format!("{why}{hint}"));
                }
                let is_there = table.is_some() || rpc || unservable.iter().any(|of| of.is(&name.0, &name.1));
                if named && (!is_there || reaches && table.is_none()) {
                    let unquoted = (unquoted(&name.0), unquoted(&name.1));
                    if unquoted != name && tables.contains_key(&unquoted) {
                        let (schema, table) = unquoted;
                        return Err(format!(
                            "no such table to grant; grants name tables without SQL quotes: write \"{schema}.{table}\""
                        ));
                    }
                    return Err("no such table to grant".to_owned());
                }
                if named && calls && !rpc {
                    return Err("no such RPC to grant".to_owned());
                }
                table.map(|table| granted(&ctx, table, specs)).transpose()
            });
            match fits {
                Ok(verbs) => {
                    if calls && rpc {
                        fitting.calls.insert(name.clone());
                    }
                    if let Some(verbs) = verbs.filter(|verbs| !verbs.is_empty()) {
                        fitting.grants.insert(name, verbs);
                    }
                }
                Err(why) => {
                    problems.push((format!("{}.{}", name.0, name.1), why.clone()));
                    let was = before.and_then(|before| before.table(&name.0, &name.1)).filter(|_| named);
                    if bad.is_none() && table.is_none() && was.is_none() {
                        continue;
                    }
                    let is_rpc = bad.is_some_and(|of| of.is_rpc);
                    let told = match (bad, table) {
                        (Some(of), _) => of.told,
                        (None, None) => "it no longer exists in its source database",
                        (None, Some(_)) => "its schema changed and no longer fits its grant",
                    };
                    let known = table.cloned().or_else(|| before?.table(&name.0, &name.1)).filter(|_| !is_rpc);
                    let known = known.map(|mut table| {
                        table.verbs.retain(|verb| specs.iter().any(|spec| spec.verb == *verb));
                        table
                    });
                    fitting.broken.push((Unservable { schema: name.0, name: name.1, is_rpc, why, told }, known));
                }
            }
        }
        (fitting, problems)
    }

    /// These grants, and those beneath, with every `$name` bound to `context`; `None` when no filter names one.
    fn bound(&self, context: &Context) -> Result<Option<Self>, Unbound> {
        let inner = self.inner.bind(context)?;
        let mut all = self.grants.values().flat_map(HashMap::values);
        if inner.is_none() && all.all(|granted| granted.filter.is_bound() && granted.check.is_bound()) {
            return Ok(None);
        }
        let ctx = SessionContext::new();
        let mut grants = HashMap::new();
        for ((schema, table), verbs) in &self.grants {
            let mut bound_verbs = HashMap::new();
            for (verb, granted) in verbs {
                let bound =
                    |rows: &Rows| rows.bound(&ctx, context).map_err(|e| e.of(&format!("{schema}.{table}: {verb}")));
                let granted = Granted { filter: bound(&granted.filter)?, check: bound(&granted.check)? };
                bound_verbs.insert(*verb, granted);
            }
            grants.insert((schema.clone(), table.clone()), bound_verbs);
        }
        let inner = inner.unwrap_or_else(|| Arc::clone(&self.inner));
        Ok(Some(Self { inner, grants, calls: self.calls.clone(), broken: self.broken.clone() }))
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
            .chain(self.broken.iter().filter_map(|(_, known)| known.clone()))
            .collect()
    }

    fn unservable(&self) -> Vec<Unservable> {
        self.broken.iter().map(|(of, _)| of.clone()).collect()
    }

    fn refuses(&self, schema: &str, table: &str, verb: &str) -> Option<String> {
        self.inner.refuses(schema, table, verb)
    }

    fn view(&self, schema: &str, name: &str) -> Option<Result<LogicalPlan, DataFusionError>> {
        self.granted(schema, name, "select")?;
        self.inner.view(schema, name)
    }

    fn reading_can_fail(&self, schema: &str, table: &str) -> bool {
        self.inner.reading_can_fail(schema, table)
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
        let own = self.granted(schema, table, verb).map_or(Grant::No, |granted| granted.filter.grant());
        self.inner.grant(schema, table, verb).and(own)
    }

    fn write_policy(&self, schema: &str, table: &str, verb: &str) -> Grant {
        let own = self.granted(schema, table, verb).map_or(Grant::No, |granted| granted.check.grant());
        self.inner.write_policy(schema, table, verb).and(own)
    }

    fn rpcs(&self) -> Vec<(String, String, Arc<Rpc>)> {
        let mut rpcs = self.inner.rpcs();
        rpcs.retain(|(schema, name, _)| self.calls.contains(&(schema.clone(), name.clone())));
        rpcs
    }

    fn has_function(&self, name: &str, args: &[Type]) -> bool {
        self.inner.has_function(name, args)
    }

    fn bind(&self, context: &Context) -> Result<Option<Arc<dyn Database>>, Unbound> {
        Ok(self.bound(context)?.map(|bound| Arc::new(bound) as Arc<dyn Database>))
    }

    fn table(&self, schema: &str, name: &str) -> Option<TableInfo> {
        self.tables().into_iter().find(|t| t.schema == schema && t.name == name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_what_a_filter_reads() {
        let names = named("cat = $tenant AND (region = $region OR note = '$not' OR owner = $tenant)").unwrap();
        assert_eq!(names, BTreeSet::from(["region".to_owned(), "tenant".to_owned()]));
        assert!(named("cat =").is_err());
    }

    #[test]
    fn binds_for_people_to_read() {
        let context: Context = Arc::new(BTreeMap::from([
            ("region".to_owned(), ScalarValue::Utf8(Some("North 'A'".to_owned()))),
            ("n".to_owned(), ScalarValue::Int64(Some(7))),
        ]));
        let bound = bound_sql("region = $region AND n > $n AND t = $tenant", &context).unwrap();
        assert_eq!(bound, "region = 'North ''A''' AND n > 7 AND t = $tenant");
    }
}
