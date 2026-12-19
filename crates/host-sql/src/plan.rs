//! The host's SQL, planned by DataFusion over the tables of a `Session`, and held to what a client's plan is.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::catalog::view::ViewTable;
use datafusion::catalog::{CatalogProvider, TableProvider};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, DFSchema, TableReference};
use datafusion::datasource::empty::EmptyTable;
use datafusion::datasource::provider_as_source;
use datafusion::execution::SessionState;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{DmlStatement, Expr, LogicalPlan, LogicalPlanBuilder, Projection, WriteOp, col};
use datafusion::sql::parser::{DFParserBuilder, Statement};
use datafusion::sql::sqlparser::dialect::dialect_from_str;

use n6k_fusion_core::align::{aligned, aligned_expr};
use n6k_fusion_core::database::{Database, TableInfo};
use n6k_fusion_core::unsupported;
use n6k_fusion_core::view;
use n6k_fusion_core::write::{Action, ROW_ID, TARGET, coerced};
use n6k_fusion_crossing::error::LinkError;
use n6k_fusion_crossing::security::{check_calls, check_functions, check_logical};
use n6k_fusion_crossing::session::{Name, Session};
use n6k_fusion_executor_datafusion::functions;

/// The schema a name without one is of.
const SCHEMA: &str = "main";

pub enum Planned {
    Read(LogicalPlan),
    Write(Box<Written>),
}

pub struct Written {
    pub catalog: String,
    pub database: Arc<dyn Database>,
    pub table: TableInfo,
    pub action: Action,
    pub condition: Option<Expr>,
    /// Of an INSERT: its rows, as `c0, c1, …`.
    pub source: Option<LogicalPlan>,
}

impl Written {
    pub fn verb(&self) -> &'static str {
        match self.action {
            Action::Insert(_) => "insert",
            Action::Update(_) => "update",
            Action::Delete => "delete",
            Action::Merge(_) => "merge",
        }
    }
}

/// The statements of `sql`, in the dialect they are planned in.
pub fn statements(sql: &str) -> Result<Vec<Statement>, LinkError> {
    let options = ConfigOptions::default();
    let named = options.sql_parser.dialect;
    let dialect = dialect_from_str(named)
        .ok_or_else(|| LinkError::invalid_input(format!("the SQL dialect {named} is not known")))?;
    let mut parser = DFParserBuilder::new(sql)
        .with_dialect(dialect.as_ref())
        .with_recursion_limit(options.sql_parser.recursion_limit.get())
        .build()?;
    Ok(parser.parse_statements()?.into())
}

/// `default` is the catalog of a name without one. Also the tables it reads, which the client may read.
pub async fn plan(
    session: &Session,
    default: Option<&str>,
    statement: Statement,
) -> Result<(Planned, Vec<Name>), LinkError> {
    let mut state = session.context.state();
    let options = state.config_mut().options_mut();
    options.catalog.default_catalog = default.unwrap_or_default().to_owned();
    options.catalog.default_schema = SCHEMA.to_owned();
    let mut named = Vec::new();
    let mut catalogs: HashMap<String, Arc<MemoryCatalogProvider>> = HashMap::new();
    for reference in state.resolve_table_references(&statement)? {
        let resolved = reference.clone().resolve(default.unwrap_or_default(), SCHEMA);
        let (catalog, schema, name) = (&*resolved.catalog, &*resolved.schema, &*resolved.table);
        if let Some(why) = session.why_broken(Some(catalog), schema, name) {
            return Err(LinkError::invalid_input(why));
        }
        let Some((part, table)) = session.find(Some(catalog), schema, name) else {
            if let Some(why) = session.why_gone(catalog) {
                return Err(LinkError::invalid_input(why));
            }
            return Err(LinkError::refused(format!("the table {reference}")));
        };
        let provider: Arc<dyn TableProvider> = match Session::provider(part, &table)? {
            Some(provider) => {
                named.push((part.name.clone(), table.schema.clone(), table.name.clone()));
                // Scanned by its whole name, which the database knows it by, and without the row id a client names alone.
                let whole = TableReference::full(catalog, schema, name);
                let scan = LogicalPlanBuilder::scan(whole, provider_as_source(provider), None)?;
                let columns =
                    visible(&table).fields().iter().map(|f| col(Column::from_name(f.name()))).collect::<Vec<_>>();
                Arc::new(ViewTable::new(scan.project(columns)?.build()?, None))
            }
            // Only for a write to name: a scan of it is refused.
            None => Arc::new(EmptyTable::new(visible(&table))),
        };
        let held = catalogs.entry(catalog.to_owned()).or_insert_with(|| {
            let held = Arc::new(MemoryCatalogProvider::new());
            session.context.register_catalog(catalog, Arc::clone(&held) as _);
            held
        });
        if held.schema(schema).is_none() {
            held.register_schema(schema, Arc::new(MemorySchemaProvider::new()))?;
        }
        let schema = held.schema(schema).expect("registered above");
        if !schema.table_exist(name) {
            schema.register_table(name.to_owned(), provider)?;
        }
    }
    let plan = state.statement_to_plan(statement).await?;
    let planned = match plan {
        LogicalPlan::Dml(dml) => Planned::Write(Box::new(write(&state, session, default, dml, &named)?)),
        read => Planned::Read(checked(&state, read, &named)?),
    };
    Ok((planned, named))
}

/// What a client's read is held to, once typed as DataFusion runs it.
fn checked(state: &SessionState, plan: LogicalPlan, named: &[Name]) -> Result<LogicalPlan, LinkError> {
    check_logical(&plan, named, &[])?;
    let plan = state.analyzer().execute_and_check(plan, state.config_options(), |_, _| {})?;
    check_functions(&plan)?;
    let plan = functions::as_listed(plan)?;
    unsupported::refuse_any(plan.schema())?;
    Ok(view::expanded(aligned(plan)?)?)
}

fn write(
    state: &SessionState,
    session: &Session,
    default: Option<&str>,
    dml: DmlStatement,
    named: &[Name],
) -> Result<Written, LinkError> {
    let resolved = dml.table_name.clone().resolve(default.unwrap_or_default(), SCHEMA);
    let (part, table) = session
        .find(Some(&resolved.catalog), &resolved.schema, &resolved.table)
        .ok_or_else(|| LinkError::refused(format!("the table {}", dml.table_name)))?;
    let (catalog, database) = (part.name.clone(), Arc::clone(&part.database));
    let whole = TableReference::full(catalog.as_str(), table.schema.as_str(), table.name.as_str());
    let target = Arc::new(target_schema(&table)?);
    let expr = |expr: Expr| own_expr(expr, &target);
    let input = Arc::unwrap_or_clone(dml.input);
    let (action, condition, source) = match dml.op {
        WriteOp::Insert(InsertOp::Append) => {
            let (columns, source) = inserted(input, &table)?;
            (Action::Insert(columns), None, Some(checked(state, source, named)?))
        }
        WriteOp::Update => {
            let LogicalPlan::Projection(Projection { expr: values, input, .. }) = input else {
                return Err(LinkError::not_implemented("n6k-fusion does not serve this UPDATE"));
            };
            let condition = condition_of(Arc::unwrap_or_clone(input), &whole)?;
            let fields = visible(&table);
            let mut set = Vec::new();
            for (value, field) in values.into_iter().zip(fields.fields()) {
                let value = value.unalias();
                if !matches!(&value, Expr::Column(column) if column.name == *field.name()) {
                    set.push((field.name().clone(), expr(value)?));
                }
            }
            if set.is_empty() {
                return Err(LinkError::invalid_input("an UPDATE sets no column"));
            }
            (Action::Update(set), condition.map(expr).transpose()?, None)
        }
        WriteOp::Delete => (Action::Delete, condition_of(input, &whole)?.map(expr).transpose()?, None),
        op => return Err(LinkError::not_implemented(format!("n6k-fusion does not serve {}", op.name()))),
    };
    Ok(Written { catalog, database, table, action, condition, source })
}

/// The columns of `table`, as a write's expressions name them.
fn target_schema(table: &TableInfo) -> Result<DFSchema, LinkError> {
    let readable = visible(table);
    let fields = readable
        .fields()
        .iter()
        .map(|f| (Some(TableReference::bare(TARGET)), f.as_ref().clone().with_nullable(true).into()));
    Ok(DFSchema::new_with_metadata(fields.collect(), HashMap::new())?)
}

/// `expr`, over the table a write names, as a client's write would give it.
fn own_expr(expr: Expr, target: &Arc<DFSchema>) -> Result<Expr, LinkError> {
    let reads_more =
        expr.exists(|e| Ok(matches!(e, Expr::ScalarSubquery(_) | Expr::InSubquery(_) | Expr::Exists(_))))?;
    if reads_more {
        return Err(LinkError::not_implemented("n6k-fusion does not serve a subquery in an UPDATE or DELETE"));
    }
    let expr = expr
        .transform(|e| match e {
            Expr::Column(column) => Ok(Transformed::yes(Expr::Column(Column::new(Some(TARGET), column.name)))),
            other => Ok(Transformed::no(other)),
        })?
        .data;
    let expr = coerced(expr.unalias(), target)?;
    check_calls(&expr, target)?;
    unsupported::check_expr(&expr, target)?;
    Ok(aligned_expr(expr, target)?.data)
}

/// The condition of an UPDATE's or a DELETE's rows, over a scan of the table it writes and nothing else.
fn condition_of(input: LogicalPlan, written: &TableReference) -> Result<Option<Expr>, LinkError> {
    let (condition, scanned) = match input {
        LogicalPlan::Filter(filter) => (Some(filter.predicate), Arc::unwrap_or_clone(filter.input)),
        other => (None, other),
    };
    let mut scanned = &scanned;
    loop {
        scanned = match scanned {
            LogicalPlan::SubqueryAlias(alias) => &alias.input,
            LogicalPlan::Projection(projection) if projection.expr.iter().all(|e| matches!(e, Expr::Column(_))) => {
                &projection.input
            }
            LogicalPlan::TableScan(scan) if scan.table_name == *written => return Ok(condition),
            _ => {
                return Err(LinkError::not_implemented(
                    "n6k-fusion serves an UPDATE or DELETE of one table and no other",
                ));
            }
        };
    }
}

/// The columns an INSERT sets, and its rows: DataFusion's fill those it does not set with their default.
fn inserted(input: LogicalPlan, table: &TableInfo) -> Result<(Vec<String>, LogicalPlan), LinkError> {
    let LogicalPlan::Projection(Projection { expr: values, input, .. }) = input else {
        return Err(LinkError::not_implemented("n6k-fusion does not serve this INSERT"));
    };
    let fields = visible(table);
    let mut columns = Vec::new();
    let mut set = Vec::new();
    for (value, field) in values.into_iter().zip(fields.fields()) {
        let value = value.unalias();
        let mut given = &value;
        while let Expr::Cast(cast) = given {
            given = &cast.expr;
        }
        if matches!(given, Expr::Column(_)) {
            set.push(value.alias(format!("c{}", columns.len())));
            columns.push(field.name().clone());
        }
    }
    Ok((columns, LogicalPlan::Projection(Projection::try_new(set, input)?)))
}

/// The columns of `table` but its row id.
fn visible(table: &TableInfo) -> SchemaRef {
    let readable = table.readable();
    let fields = readable.fields().iter().filter(|f| f.name() != ROW_ID).cloned();
    Arc::new(Schema::new(fields.collect::<Vec<_>>()))
}
