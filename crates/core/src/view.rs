//! Views: a `SELECT` the server's owner wrote over a database's tables, served as one of them.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::catalog::{CatalogProvider, Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, TableReference};
use datafusion::datasource::{provider_as_source, source_as_provider};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::expr::{AggregateFunctionParams, WindowFunctionDefinition, WindowFunctionParams};
use datafusion::logical_expr::{
    Aggregate, Cast, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Projection, Sort, TableScan, TableType,
    Window,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};

use crate::align::aligned;
use crate::context::Context;
use crate::database::{Commits, Database, Grant, Problems, Rpc, TableInfo, Unservable};
use crate::fence::{Fence, plan_can_fail};
use crate::split::{self, Part};
use crate::transaction::Transaction;
use crate::types::{ColumnError, Columns, Type};
use crate::unsupported::given_by;
use crate::write::{Output, Plan};

const SELECT: &str = "select";

type Name = (String, String);

/// A table as a plan names it before its rows are to be read: a view's base table, or a view in a client's plan.
#[derive(Debug)]
struct Named {
    name: Name,
    schema: SchemaRef,
    stands_for: StandsFor,
}

#[derive(Debug)]
enum StandsFor {
    Table {
        visible: Option<Expr>,
    },
    View {
        plan: LogicalPlan,
        /// Whether it leaves out rows of what it reads.
        hides: bool,
        /// Whether its own expressions can fail: a filter pushed into it would choose the rows they run on.
        fails: bool,
    },
}

#[async_trait]
impl TableProvider for Named {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _: &dyn Session,
        _: Option<&[usize]>,
        _: &[Expr],
        _: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Err(DataFusionError::Internal(format!("{:?} was not expanded", self.name)))
    }
}

fn named(scan: &TableScan) -> Option<Arc<dyn TableProvider>> {
    source_as_provider(&scan.source).ok().filter(|p| (p.as_ref() as &dyn Any).is::<Named>())
}

/// `plan` with `what` in place of each scan of a `Named`, as that scan would have given it.
fn replaced(plan: LogicalPlan, what: &dyn Fn(&Named) -> Result<LogicalPlan>) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| {
        let LogicalPlan::TableScan(scan) = &node else {
            return Ok(Transformed::no(node));
        };
        let Some(provider) = named(scan) else {
            return Ok(Transformed::no(node));
        };
        let table = (provider.as_ref() as &dyn Any).downcast_ref::<Named>().expect("`named` gives no other");
        let mut plan = LogicalPlanBuilder::from(what(table)?).alias(scan.table_name.clone())?;
        for filter in &scan.filters {
            plan = plan.filter(filter.clone())?;
        }
        if let Some(wanted) = &scan.projection {
            let columns = wanted
                .iter()
                .map(|i| Expr::Column(Column::new(Some(scan.table_name.clone()), table.schema.field(*i).name())));
            plan = plan.project(columns.collect::<Vec<_>>())?;
        }
        if scan.fetch.is_some() || scan.skip.is_some() {
            plan = plan.limit(scan.skip.unwrap_or(0), scan.fetch)?;
        }
        Ok(Transformed::yes(plan.build()?))
    })
    .map(|t| t.data)
}

fn shown(plan: LogicalPlan, visible: Option<Expr>) -> Result<LogicalPlan> {
    match visible {
        Some(visible) => LogicalPlanBuilder::from(plan).filter(visible)?.build(),
        None => Ok(plan),
    }
}

fn placeholder_table(name: &Name, schema: &SchemaRef, stands_for: StandsFor) -> Arc<dyn TableProvider> {
    Arc::new(Named { name: name.clone(), schema: Arc::clone(schema), stands_for })
}

/// The view `table` of `part`'s, for a client's plan to name: `expanded` puts its rows there, once what the client
/// wrote has been checked.
pub fn table(
    part: &Arc<Part>,
    table: &TableInfo,
    plan: LogicalPlan,
    visible: Option<Expr>,
) -> Result<Arc<dyn TableProvider>> {
    let plan = replaced(plan, &|base| {
        let StandsFor::Table { visible } = &base.stands_for else {
            return Err(DataFusionError::Internal(format!("{:?} is a view within a view", base.name)));
        };
        let provider = split::table(part, Arc::clone(&base.schema), visible.clone());
        let name = TableReference::partial(base.name.0.as_str(), base.name.1.as_str());
        LogicalPlanBuilder::scan(name, provider_as_source(provider), None)?.build()
    })?;
    let name = (table.schema.clone(), table.name.clone());
    let fails = |scan: &TableScan| {
        let schema = scan.table_name.schema().unwrap_or_default();
        Ok(part.database.reading_can_fail(schema, scan.table_name.table()))
    };
    let plan = shown(plan, visible)?;
    let stands_for = StandsFor::View { hides: hides(&plan)?, fails: plan_can_fail(&plan, &fails)?, plan };
    Ok(placeholder_table(&name, table.columns.arrow(), stands_for))
}

/// Whether `plan` leaves out rows of what it reads. What the scans leave out is not read.
fn hides(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        found |= !matches!(
            node,
            LogicalPlan::TableScan(_)
                | LogicalPlan::Projection(_)
                | LogicalPlan::SubqueryAlias(_)
                | LogicalPlan::Aggregate(_)
                | LogicalPlan::Window(_)
                | LogicalPlan::Sort(Sort { fetch: None, .. })
                | LogicalPlan::Union(_)
        );
        Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    Ok(found)
}

/// `plan` with each view's own plan in its place.
pub fn expanded(plan: LogicalPlan) -> Result<LogicalPlan> {
    let client_fails = plan_can_fail(&plan, &|_| Ok(false))?;
    replaced(plan, &|view| match &view.stands_for {
        StandsFor::View { plan, hides, fails } if *hides && (*fails || client_fails) => Ok(Fence::over(plan.clone())),
        StandsFor::View { plan, .. } => Ok(plan.clone()),
        StandsFor::Table { .. } => Err(DataFusionError::Internal(format!("{:?} is not a view", view.name))),
    })
}

struct View {
    info: TableInfo,
    plan: LogicalPlan,
}

/// `inner`, and views over what it shows. They read its tables whatever is granted above this.
pub struct Viewed {
    inner: Arc<dyn Database>,
    views: Arc<BTreeMap<Name, View>>,
    unfit: Vec<Unservable>,
}

impl Viewed {
    /// With those of `views`, `(schema, name, SQL)`, that fit. One may read those before it.
    pub fn of_those_that_fit(
        inner: &Arc<dyn Database>,
        views: Vec<(String, String, String)>,
    ) -> Result<(Self, Problems)> {
        let planner = Planner::new()?;
        for table in inner.tables() {
            planner.add(&table)?;
        }
        let mut fitting = BTreeMap::new();
        let mut problems = Problems::new();
        let mut unfit = Vec::new();
        for (schema, name, sql) in views {
            let view = match planner.has(&schema, &name) {
                true => Err(DataFusionError::Plan("there is a table or view of that name already".to_owned())),
                false => planner.view(&schema, &name, &sql),
            };
            match view {
                Ok(view) => {
                    planner.add(&view.info)?;
                    fitting.insert((schema, name), view);
                }
                Err(e) => {
                    let why = e.strip_backtrace();
                    problems.push((format!("{schema}.{name}"), why.clone()));
                    let told = "it is a view that no longer fits what it reads";
                    unfit.push(Unservable { schema, name, is_rpc: false, why, told });
                }
            }
        }
        Ok((Self { inner: Arc::clone(inner), views: Arc::new(fitting), unfit }, problems))
    }

    fn find(&self, schema: &str, name: &str) -> Option<&View> {
        self.views.get(&(schema.to_owned(), name.to_owned()))
    }

    /// The plan of a view, down to the tables it reads.
    fn plan(&self, view: &View) -> Result<LogicalPlan> {
        replaced(view.plan.clone(), &|base| {
            let (schema, name) = &base.name;
            if let Some(view) = self.find(schema, name) {
                return self.plan(view);
            }
            let visible = match self.inner.grant(schema, name, SELECT) {
                Grant::No => return Err(DataFusionError::Plan(format!("{schema}.{name} is not granted"))),
                grant => grant.filter().cloned(),
            };
            if let Some(plan) = self.inner.view(schema, name) {
                return shown(plan?, visible);
            }
            let provider = placeholder_table(&base.name, &base.schema, StandsFor::Table { visible });
            LogicalPlanBuilder::scan(
                TableReference::partial(schema.as_str(), name.as_str()),
                provider_as_source(provider),
                None,
            )?
            .build()
        })
    }
}

#[async_trait]
impl Database for Viewed {
    fn tables(&self) -> Vec<TableInfo> {
        let mut tables = self.inner.tables();
        tables.extend(self.views.values().map(|view| view.info.clone()));
        tables
    }

    fn view(&self, schema: &str, name: &str) -> Option<Result<LogicalPlan>> {
        match self.find(schema, name) {
            Some(view) => Some(self.plan(view)),
            None => self.inner.view(schema, name),
        }
    }

    fn unservable(&self) -> Vec<Unservable> {
        let mut all = self.inner.unservable();
        all.extend(self.unfit.iter().cloned());
        all
    }

    fn refuses(&self, schema: &str, table: &str, verb: &str) -> Option<String> {
        match self.find(schema, table) {
            Some(_) => (verb != SELECT).then(|| "it is a view".to_owned()),
            None => self.inner.refuses(schema, table, verb),
        }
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

    async fn begin(&self, single_read: bool) -> Result<Arc<dyn Transaction>> {
        self.inner.begin(single_read).await
    }

    async fn execute(&self, transaction: Arc<dyn Transaction>, plan: Plan) -> Result<Output> {
        self.inner.execute(transaction, plan).await
    }

    fn grant(&self, schema: &str, table: &str, verb: &str) -> Grant {
        match self.find(schema, table) {
            Some(_) if verb == SELECT => Grant::All,
            Some(_) => Grant::No,
            None => self.inner.grant(schema, table, verb),
        }
    }

    fn write_policy(&self, schema: &str, table: &str, verb: &str) -> Grant {
        match self.find(schema, table) {
            Some(_) => Grant::No,
            None => self.inner.write_policy(schema, table, verb),
        }
    }

    fn rpcs(&self) -> Vec<(String, String, Arc<Rpc>)> {
        self.inner.rpcs()
    }

    fn bind(&self, context: &Context) -> Result<Option<Arc<dyn Database>>, String> {
        let bound = self.inner.bind(context)?;
        let unfit = || self.unfit.clone();
        Ok(bound
            .map(|inner| Arc::new(Self { inner, views: Arc::clone(&self.views), unfit: unfit() }) as Arc<dyn Database>))
    }

    fn has_function(&self, name: &str, args: &[Type]) -> bool {
        self.inner.has_function(name, args)
    }
}

/// Plans views over the tables it has been given.
struct Planner {
    context: SessionContext,
    catalog: Arc<MemoryCatalogProvider>,
    columns: Mutex<BTreeMap<Name, Columns>>,
}

impl Planner {
    fn new() -> Result<Self> {
        let mut config = SessionConfig::new().with_default_catalog_and_schema("view", "main");
        config.options_mut().sql_parser.map_string_types_to_utf8view = false;
        let state = SessionStateBuilder::new().with_config(config).with_default_features().build();
        let context = SessionContext::new_with_state(state);
        let catalog = Arc::new(MemoryCatalogProvider::new());
        context.register_catalog("view", Arc::clone(&catalog) as _);
        catalog.register_schema("main", Arc::new(MemorySchemaProvider::new()))?;
        Ok(Self { context, catalog, columns: Mutex::default() })
    }

    fn has(&self, schema: &str, name: &str) -> bool {
        self.catalog.schema(schema).is_some_and(|schema| schema.table_exist(name))
    }

    fn add(&self, table: &TableInfo) -> Result<()> {
        if self.catalog.schema(&table.schema).is_none() {
            self.catalog.register_schema(&table.schema, Arc::new(MemorySchemaProvider::new()))?;
        }
        let name = (table.schema.clone(), table.name.clone());
        let provider = placeholder_table(&name, table.columns.arrow(), StandsFor::Table { visible: None });
        self.columns.lock().expect("columns lock poisoned").insert(name, table.columns.clone());
        let schema = self.catalog.schema(&table.schema).expect("registered above");
        schema.register_table(table.name.clone(), provider).map(drop)
    }

    fn columns_of(&self, scan: &TableScan) -> Option<Columns> {
        let name = (scan.table_name.schema().unwrap_or("main").to_owned(), scan.table_name.table().to_owned());
        self.columns.lock().expect("columns lock poisoned").get(&name).cloned()
    }

    fn view(&self, schema: &str, name: &str, sql: &str) -> Result<View> {
        let state = self.context.state();
        let plan = futures::executor::block_on(state.create_logical_plan(sql))?;
        ensure_plain_select(&plan)?;
        let reasons = given_by(&plan, &|scan| self.columns_of(scan))?;
        let plan = aligned(plan)?;
        // Typed now, so that its columns are what they will be when it runs.
        let plan = state.analyzer().execute_and_check(plan, state.config_options(), |_, _| {})?;
        let plan = served(checked_sums(plan)?)?;
        let info = TableInfo {
            schema: schema.to_owned(),
            name: name.to_owned(),
            columns: Columns::try_from(plan.schema().as_arrow())?.with_reasons(reasons),
            primary_keys: Vec::new(),
            unique_keys: Vec::new(),
            row_ids: false,
            verbs: vec![SELECT],
        };
        Ok(View { info, plan })
    }
}

/// It is a `SELECT` of the database's tables, and nothing else.
fn ensure_plain_select(plan: &LogicalPlan) -> Result<()> {
    let only = SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false);
    only.verify_plan(plan)?;
    let refuse = |what: String| Err(DataFusionError::Plan(format!("a view is one SELECT, without {what}")));
    plan.apply_with_subqueries(|node| {
        match node {
            LogicalPlan::Explain(_)
            | LogicalPlan::Analyze(_)
            | LogicalPlan::RecursiveQuery(_)
            | LogicalPlan::Extension(_) => {
                return refuse(format!("a {} node", node.display()));
            }
            LogicalPlan::TableScan(scan) if named(scan).is_none() => {
                return refuse(format!("{}, which is not a table", scan.table_name));
            }
            _ => {}
        }
        node.apply_expressions(|e| {
            e.apply(|e| match e {
                Expr::Placeholder(p) => refuse(format!("the parameter {}", p.id)),
                _ => Ok(TreeNodeRecursion::Continue),
            })
        })
    })?;
    Ok(())
}

/// Its columns, as a client can read them.
fn served(plan: LogicalPlan) -> Result<LogicalPlan> {
    let mut names = std::collections::HashSet::new();
    let columns = plan.schema().iter().map(|(qualifier, field)| {
        if !names.insert(field.name().to_lowercase()) {
            return Err(DataFusionError::Plan(format!("two of its columns are named {:?}", field.name())));
        }
        let column = Expr::Column(Column::new(qualifier.cloned(), field.name()));
        let served = match field.data_type() {
            // A NULL on its own has no type.
            DataType::Null => DataType::Int32,
            _ => {
                let served = Type::try_from(field.as_ref());
                DataType::from(&served.map_err(|error| ColumnError { column: field.name().clone(), error })?)
            }
        };
        let column = if served == *field.data_type() { column } else { cast(column, served) };
        Ok(column.alias(field.name()))
    });
    let columns = columns.collect::<Result<Vec<_>>>()?;
    Projection::try_new(columns, Arc::new(plan)).map(LogicalPlan::Projection)
}

fn cast(expr: Expr, to: DataType) -> Expr {
    Expr::Cast(Cast::new(Box::new(expr), to))
}

/// Wide enough for any sum of 64-bit integers.
const WIDE: DataType = DataType::Decimal128(38, 0);

/// `plan` with each sum of integers failing where it overflows, as a database's does: DataFusion's own wraps.
fn checked_sums(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| {
        let wide = match &node {
            LogicalPlan::Aggregate(aggregate) => {
                let Some(exprs) = widened(&aggregate.aggr_expr, &aggregate.input)? else {
                    return Ok(Transformed::no(node));
                };
                let input = Arc::clone(&aggregate.input);
                LogicalPlan::Aggregate(Aggregate::try_new(input, aggregate.group_expr.clone(), exprs)?)
            }
            LogicalPlan::Window(window) => {
                let Some(exprs) = widened(&window.window_expr, &window.input)? else {
                    return Ok(Transformed::no(node));
                };
                LogicalPlan::Window(Window::try_new(exprs, Arc::clone(&window.input))?)
            }
            _ => return Ok(Transformed::no(node)),
        };
        let columns = node.schema().iter().zip(wide.schema().iter()).map(|((of, was), (qualifier, is))| {
            let column = Expr::Column(Column::new(qualifier.cloned(), is.name()));
            match was.data_type() == is.data_type() {
                true => column,
                false => cast(column, was.data_type().clone()).alias_qualified(of.cloned(), was.name()),
            }
        });
        Projection::try_new(columns.collect(), Arc::new(wide)).map(|p| Transformed::yes(LogicalPlan::Projection(p)))
    })
    .map(|t| t.data)
}

/// `exprs`, over `input`, with sums of integers made of decimals; `None` if none is one.
fn widened(exprs: &[Expr], input: &LogicalPlan) -> Result<Option<Vec<Expr>>> {
    let mut any = false;
    let mut all = Vec::new();
    for expr in exprs {
        let wide = expr.clone().transform(|e| {
            let sums = |name: &str, args: &[Expr]| {
                Ok::<_, DataFusionError>(
                    name == "sum" && args.len() == 1 && args[0].get_type(input.schema())?.is_integer(),
                )
            };
            Ok(match e {
                Expr::AggregateFunction(mut call) if sums(call.func.name(), &call.params.args)? => {
                    let AggregateFunctionParams { args, .. } = &mut call.params;
                    args[0] = cast(args[0].clone(), WIDE);
                    Transformed::yes(Expr::AggregateFunction(call))
                }
                Expr::WindowFunction(mut call)
                    if matches!(call.fun, WindowFunctionDefinition::AggregateUDF(_))
                        && sums(call.fun.name(), &call.params.args)? =>
                {
                    let WindowFunctionParams { args, .. } = &mut call.params;
                    args[0] = cast(args[0].clone(), WIDE);
                    Transformed::yes(Expr::WindowFunction(call))
                }
                other => Transformed::no(other),
            })
        })?;
        any |= wide.transformed;
        all.push(wide.data);
    }
    Ok(any.then_some(all))
}
