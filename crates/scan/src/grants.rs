//! A source's grants, whose filters are DataFusion's.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::Expr;
use datafusion::prelude::SessionContext;
use datafusion_substrait::logical_plan::producer::to_substrait_extended_expr;
use futures::FutureExt;
use n6k_fusion_common::grants::{lacks, needs};
use n6k_fusion_common::{context, grants};
use n6k_fusion_protocol::provider::{
    Context, Declared, Error, GrantSpec, Problems, RpcSignature, Table, Unbound, Unservable, VerbSpec, Write,
};

use n6k_fusion_protocol::substrait::proto::Expression;
use n6k_fusion_protocol::substrait::proto::expression_reference::ExprType;

use crate::align::aligned_expr;
use crate::error::external;
use crate::reader::{self, Reader};
use crate::scanned::{ScannedRows, Source, SourceTable, state};
use crate::table::Tables;
use crate::types::Type;
use crate::unsupported;

/// Rows a verb reaches: all of them, or those the filter keeps. A filter naming `$name` holds
/// placeholders until `bound` to a connection's context.
#[derive(Clone)]
enum Rows {
    All,
    Where { sql: String, expr: Expr, schema: Arc<DFSchema>, bound: bool },
}

impl Rows {
    fn new(ctx: &SessionContext, table: &Table, sql: Option<String>) -> Result<Self, String> {
        let Some(sql) = sql else {
            return Ok(Self::All);
        };
        let explain = |e: DataFusionError| format!("filter {sql:?}: {e}");
        let schema = Arc::new(DFSchema::try_from(table.columns.as_ref().clone()).map_err(explain)?);
        let expr = ctx.parse_sql_expr(&sql, &schema).map_err(explain)?;
        unsupported::check_expr(&expr, &schema).map_err(explain)?;
        if has_placeholders(&expr) {
            return Ok(Self::Where { sql, expr, schema, bound: false });
        }
        let expr = checked(ctx, expr, &schema).map_err(explain)?;
        Ok(Self::Where { sql, expr, schema, bound: true })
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

    /// Which rows, once bound; `None` for all.
    fn filter(&self) -> Option<&Expr> {
        match self {
            Self::All => None,
            Self::Where { expr, .. } => Some(expr),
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

/// What a `$name` may be: text, a number or a boolean, or nothing.
fn scalar(value: &rmpv::Value) -> Option<ScalarValue> {
    Some(match value {
        rmpv::Value::Nil => ScalarValue::Null,
        rmpv::Value::Boolean(is) => ScalarValue::from(*is),
        rmpv::Value::Integer(number) => ScalarValue::from(number.as_i64()?),
        rmpv::Value::F32(number) => ScalarValue::from(f64::from(*number)),
        rmpv::Value::F64(number) => ScalarValue::from(*number),
        rmpv::Value::String(text) => ScalarValue::from(text.as_str()?),
        rmpv::Value::Binary(_) | rmpv::Value::Array(_) | rmpv::Value::Map(_) | rmpv::Value::Ext(..) => return None,
    })
}

/// The `$name`s of `expr` that `context` has no value for.
fn missing(expr: &Expr, context: &Context) -> BTreeSet<String> {
    let mut missing = BTreeSet::new();
    let visit = |e: &Expr| {
        if let Expr::Placeholder(placeholder) = e {
            let name = placeholder.id.trim_start_matches('$');
            if context.get(name).and_then(scalar).is_none() {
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
            let value = context.get(name).and_then(scalar);
            let value = value.ok_or_else(|| DataFusionError::Plan(lacks(name)))?;
            let value = match &placeholder.field {
                Some(field) if !value.is_null() => {
                    let fitted = Type::try_from(field.as_ref())
                        .and_then(|of| of.fit(&value.to_array().map_err(|_| crate::types::TypeError::Missing)?));
                    let fitted = fitted.map_err(external)?;
                    ScalarValue::try_from_array(&fitted, 0)?
                }
                Some(field) => ScalarValue::try_new_null(field.data_type())?,
                None => value,
            };
            Ok(Transformed::yes(Expr::Literal(value, None)))
        })
        .map(|t| t.data)
}

/// `filter`, over the columns of `schema`, as a plan says it, and the functions it calls; `None` where what a plan can say
/// would not be read back as the same.
pub fn in_plan(filter: &Expr, schema: &Schema) -> Option<(Expression, Vec<Declared>)> {
    let schema = Arc::new(DFSchema::try_from(schema.clone()).ok()?);
    let state = state().ok()?;
    let field = Arc::new(Field::new("filter", DataType::Boolean, true));
    let mut said = to_substrait_extended_expr(&[(filter, &field)], &schema, &state).ok()?;
    let said_as = said.referred_expr.pop()?.expr_type?;
    let ExprType::Expression(expression) = said_as else { return None };
    let extensions = reader::extensions(&said.extensions).ok()?;
    let nothing = Tables::new(Arc::new(NoTables), Grants::default(), Arc::default());
    let reader = Reader::new(&extensions, &state, &nothing);
    let read = reader.expression(&expression, &schema).now_or_never()?.ok()?;
    (read == *filter).then_some((expression, said.extensions))
}

struct NoTables;

#[async_trait]
impl Source for NoTables {
    fn tables(&self) -> Vec<SourceTable> {
        Vec::new()
    }

    async fn scan(
        &self,
        schema: &str,
        table: &str,
        _: &[String],
        _: &[Expr],
        _: Option<&Expr>,
    ) -> Result<ScannedRows, Error> {
        Err(Error::refused(format!("the table {:?}", [schema, table])))
    }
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

impl context::Include for Include {
    /// Not for a client whose context lacks a name, or has a value the condition fails on. Each reason is logged once.
    fn allows(&self, context: &context::Context) -> bool {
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
}

#[derive(Clone)]
struct Granted {
    filter: Rows,
    check: Rows,
}

/// Of a source's tables.
#[derive(Clone, Default)]
pub struct Grants(grants::Grants<Granted>);

impl Grants {
    /// Those of `specs` that fit `tables`, and what does not. `before` is what clients knew of them.
    /// `unservable`: what of the source cannot be served, which a grant may name.
    pub fn new(
        tables: &[Table],
        rpcs: &[RpcSignature],
        unservable: &[Unservable],
        specs: Vec<GrantSpec>,
        before: &[Table],
    ) -> (Self, Problems) {
        Self::where_filtered(tables, rpcs, unservable, specs, before, |_| true)
    }

    /// As `new`, where only a `select` may have a filter.
    pub fn of_reads(
        tables: &[Table],
        rpcs: &[RpcSignature],
        specs: Vec<GrantSpec>,
        before: &[Table],
    ) -> (Self, Problems) {
        Self::where_filtered(tables, rpcs, &[], specs, before, |verb| verb == "select")
    }

    fn where_filtered(
        tables: &[Table],
        rpcs: &[RpcSignature],
        unservable: &[Unservable],
        specs: Vec<GrantSpec>,
        before: &[Table],
        may: impl Fn(&str) -> bool,
    ) -> (Self, Problems) {
        let ctx = SessionContext::new();
        let reads = |table: &Table, spec: &VerbSpec| {
            if !may(&spec.verb) && (spec.filter.is_some() || spec.check.is_some()) {
                return Err("has a filter, which only the table's own provider can apply to a write".to_owned());
            }
            Ok(Granted {
                filter: Rows::new(&ctx, table, spec.filter.clone())?,
                check: Rows::new(&ctx, table, spec.check.clone())?,
            })
        };
        let (grants, problems) = grants::Grants::new(tables, rpcs, unservable, specs, before, reads);
        (Self(grants), problems)
    }

    /// With every `$name` bound to `context`.
    pub fn bound(&self, context: &Context) -> Result<Self, Unbound> {
        let ctx = SessionContext::new();
        let bound = self.0.each(|of, granted| {
            let bound = |rows: &Rows| {
                rows.bound(&ctx, context)
                    .map_err(|e| Unbound { told: format!("{of} {}", e.told), logged: format!("{of} {}", e.logged) })
            };
            Ok(Granted { filter: bound(&granted.filter)?, check: bound(&granted.check)? })
        });
        bound.map(Self)
    }

    pub fn shown(&self, tables: Vec<Table>) -> Vec<Table> {
        self.0.shown(tables)
    }

    pub fn check(&self, write: &Write) -> Result<(), Error> {
        self.0.check(write)
    }

    pub fn callable(&self, rpcs: Vec<RpcSignature>) -> Vec<RpcSignature> {
        self.0.callable(rpcs)
    }

    pub fn calls(&self, schema: &str, rpc: &str) -> bool {
        self.0.calls(schema, rpc)
    }

    /// The rows `verb` reaches of those a `select` does, and what it makes of one must be; `None` where it is not
    /// granted. Every row where there is no filter.
    pub fn verb(&self, schema: &str, table: &str, verb: &str) -> Option<(Option<&Expr>, Option<&Expr>)> {
        let granted = self.0.get(schema, table, verb)?;
        Some((granted.filter.filter(), granted.check.filter()))
    }

    /// And every row of a table, to read.
    pub fn show(&mut self, schema: &str, table: &str) {
        self.0.add(schema, table, "select", Granted { filter: Rows::All, check: Rows::All });
    }

    pub fn why_broken(&self, schema: &str, table: &str) -> Option<String> {
        self.0.why_broken(schema, table)
    }

    pub fn unservable(&self) -> Vec<Unservable> {
        self.0.unservable()
    }

    /// The rows of a table a `select` reaches: every one is `Some(None)`, and `None` where it is not granted.
    pub fn select(&self, schema: &str, table: &str) -> Option<Option<&Expr>> {
        Some(self.0.get(schema, table, "select")?.filter.filter())
    }
}
