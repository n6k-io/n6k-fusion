//! Cuts a plan into what each database runs. What none can run is left to DataFusion.

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::DFSchemaRef;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{
    Expr, Extension, LogicalPlan, Subquery, TableScan, TableSource, TableType, UserDefinedLogicalNodeCore,
};
use datafusion::optimizer::{Optimizer, OptimizerConfig, OptimizerRule};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PhysicalExpr, PlanProperties,
};
use datafusion_federation::{
    FederatedPlanNode, FederatedTableProviderAdaptor, FederatedTableSource, FederationPlanner, FederationProvider,
    get_table_source,
};
use futures::TryStreamExt;

use crate::context::{self, Scope};
use crate::database::Database;
use crate::error::of_database;
use crate::transaction::Transactions;
use crate::write::{Output, Plan};

/// A database as one statement reads it.
pub struct Part {
    /// What it is served as: only its own tables may share a piece.
    pub name: String,
    pub database: Arc<dyn Database>,
    /// The client transaction's; absent for a statement alone in its own.
    pub transactions: Option<Arc<Transactions>>,
    /// The client's. DataFusion may run a piece on a task of its own, where none is current.
    pub scope: Scope,
}

impl fmt::Debug for Part {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name)
    }
}

impl Part {
    async fn read(&self, plan: LogicalPlan) -> Result<SendableRecordBatchStream> {
        let tables = scanned(&plan);
        let rows = self.rows(plan).await.map_err(|error| of_database(&self.name, &tables, error))?;
        let (schema, name) = (rows.schema(), self.name.clone());
        let rows = rows.map_err(move |error| of_database(&name, &tables, error));
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)))
    }

    async fn rows(&self, plan: LogicalPlan) -> Result<SendableRecordBatchStream> {
        let transaction = match &self.transactions {
            Some(transactions) => transactions.get_or_begin(&self.name, &*self.database).await?,
            None => self.database.begin(true).await?,
        };
        match self.database.execute(transaction, Plan::Read(plan)).await? {
            Output::Rows(rows) => Ok(rows),
            Output::Count(_) => Err(DataFusionError::Internal(format!("{} answered a read with a count", self.name))),
        }
    }
}

/// The tables `plan` reads, as `schema.table`.
fn scanned(plan: &LogicalPlan) -> Vec<String> {
    let mut tables = Vec::new();
    let mut note = |scan: &TableScan| {
        let name = &scan.table_name;
        let name = name.schema().map_or_else(|| name.table().to_owned(), |schema| format!("{schema}.{}", name.table()));
        if !tables.contains(&name) {
            tables.push(name);
        }
    };
    let _ = plan.apply_with_subqueries(|node| {
        match node {
            LogicalPlan::TableScan(scan) => note(scan),
            LogicalPlan::Extension(extension) => {
                if let Some(granted) = Granted::of(extension) {
                    note(&granted.scan);
                }
            }
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    });
    tables
}

#[derive(Debug)]
struct Table {
    part: Arc<Part>,
    schema: SchemaRef,
    visible: Option<Expr>,
}

/// A table of `part`'s, holding only the rows that meet `visible`.
pub fn table(part: &Arc<Part>, schema: SchemaRef, visible: Option<Expr>) -> Arc<dyn TableProvider> {
    Arc::new(FederatedTableProviderAdaptor::new(Arc::new(Table { part: Arc::clone(part), schema, visible })))
}

/// A scan of a table a client sees only some rows of. A database that does not know this node cannot run it, so none
/// can read the rest for want of asking. `rows` is to be applied before anything of the client's, the scan's own filters
/// included, runs on a row: an error can tell of a hidden one.
#[derive(Debug, PartialEq, Eq, Hash, PartialOrd)]
pub struct Granted {
    pub scan: TableScan,
    /// Over the table's columns, unqualified.
    pub rows: Expr,
}

impl Granted {
    pub fn of(node: &Extension) -> Option<&Self> {
        node.node.as_any().downcast_ref()
    }
}

impl UserDefinedLogicalNodeCore for Granted {
    fn name(&self) -> &str {
        "Granted"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        Vec::new()
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.scan.projected_schema
    }

    fn expressions(&self) -> Vec<Expr> {
        self.scan.filters.clone()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Granted: {} where {}", self.scan.table_name, self.rows)
    }

    fn with_exprs_and_inputs(&self, filters: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        if !inputs.is_empty() {
            return Err(DataFusionError::Internal("a granted scan is a leaf".to_owned()));
        }
        Ok(Self { scan: TableScan { filters, ..self.scan.clone() }, rows: self.rows.clone() })
    }
}

/// A scan, and which of its table's rows the client may see; without, all.
pub fn scan(plan: &LogicalPlan) -> Option<(&TableScan, Option<&Expr>)> {
    match plan {
        LogicalPlan::TableScan(scan) => Some((scan, None)),
        LogicalPlan::Extension(node) => Granted::of(node).map(|granted| (&granted.scan, Some(&granted.rows))),
        _ => None,
    }
}

fn table_of(scan: &TableScan) -> Result<Option<Arc<dyn FederatedTableSource>>> {
    Ok(get_table_source(&scan.source)?.filter(|s| (s.as_ref() as &dyn Any).is::<Table>()))
}

/// `plan` with each scan whose table has rows to hide made a `Granted`.
fn granted(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| {
        let LogicalPlan::TableScan(scan) = node else {
            return Ok(Transformed::no(node));
        };
        let source = table_of(&scan)?;
        let table = source.as_ref().and_then(|s| (s.as_ref() as &dyn Any).downcast_ref::<Table>());
        let table = table.ok_or_else(|| DataFusionError::Plan(format!("{} is not a served table", scan.table_name)))?;
        Ok(match table.visible.clone() {
            None => Transformed::no(LogicalPlan::TableScan(scan)),
            Some(rows) => {
                Transformed::yes(LogicalPlan::Extension(Extension { node: Arc::new(Granted { scan, rows }) }))
            }
        })
    })
    .map(|t| t.data)
}

/// The one database all of `plan`'s tables are of; `None` if they are of several, or any is of none.
fn sole(plan: &LogicalPlan) -> Result<Option<String>> {
    let mut names: Vec<Option<String>> = Vec::new();
    plan.apply_with_subqueries(|node| {
        if let Some((scan, _)) = scan(node) {
            let source = table_of(scan)?;
            let table = source.as_ref().and_then(|s| (s.as_ref() as &dyn Any).downcast_ref::<Table>());
            names.push(table.map(|t| t.part.name.clone()));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    names.dedup();
    Ok(if names.len() == 1 { names.remove(0) } else { None })
}

impl TableSource for Table {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }
}

impl FederatedTableSource for Table {
    fn federation_provider(&self) -> Arc<dyn FederationProvider> {
        Arc::new(Federation(Arc::clone(&self.part)))
    }
}

struct Federation(Arc<Part>);

impl FederationProvider for Federation {
    fn name(&self) -> &str {
        "n6k"
    }

    fn compute_context(&self) -> Option<String> {
        Some(self.0.name.clone())
    }

    fn optimizer(&self) -> Option<Arc<Optimizer>> {
        Some(Arc::new(Optimizer::with_rules(vec![Arc::new(Split(Arc::clone(&self.0)))])))
    }
}

#[derive(Debug)]
struct Split(Arc<Part>);

impl OptimizerRule for Split {
    fn name(&self) -> &str {
        "split_by_database"
    }

    fn rewrite(&self, plan: LogicalPlan, _config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        self.split(granted(plan)?).map(Transformed::yes)
    }
}

impl Split {
    /// Gives the database the largest parts of `plan` it can run.
    fn split(&self, plan: LogicalPlan) -> Result<LogicalPlan> {
        if matches!(&plan, LogicalPlan::Extension(Extension { node }) if node.name() == "Federated") {
            return Ok(plan);
        }
        if self.0.database.can_run(&plan) {
            let node = FederatedPlanNode::new(plan, Arc::new(Planner(Arc::clone(&self.0))));
            return Ok(LogicalPlan::Extension(Extension { node: Arc::new(node) }));
        }
        if let Some((scan, _)) = scan(&plan) {
            return Err(DataFusionError::NotImplemented(format!("{} cannot scan {}", self.0.name, scan.table_name)));
        }
        let inputs = plan.inputs().into_iter().cloned().map(|i| self.split(i)).collect::<Result<_>>()?;
        let exprs = plan.expressions().into_iter().map(|e| self.split_scalar_subqueries(e)).collect::<Result<_>>()?;
        plan.with_new_exprs(exprs, inputs)
    }

    fn split_scalar_subqueries(&self, expr: Expr) -> Result<Expr> {
        expr.transform(|e| match e {
            Expr::ScalarSubquery(subquery) => {
                let plan = Arc::new(self.split(subquery.subquery.as_ref().clone())?);
                Ok(Transformed::yes(Expr::ScalarSubquery(Subquery { subquery: plan, ..subquery })))
            }
            other => Ok(Transformed::no(other)),
        })
        .map(|t| t.data)
    }
}

struct Planner(Arc<Part>);

#[async_trait]
impl FederationPlanner for Planner {
    async fn plan_federation(&self, node: &FederatedPlanNode, _: &dyn Session) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = Arc::new(node.plan().schema().as_arrow().clone());
        Ok(Arc::new(Piece {
            plan: node.plan().clone(),
            part: Arc::clone(&self.0),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        }))
    }
}

#[derive(Debug)]
struct Piece {
    part: Arc<Part>,
    plan: LogicalPlan,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for Piece {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Piece of {}: {}", self.part.name, self.plan.display())
    }
}

impl ExecutionPlan for Piece {
    fn name(&self) -> &str {
        "Piece"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() { Ok(self) } else { Err(DataFusionError::Internal("a piece is a leaf".to_owned())) }
    }

    fn execute(&self, _partition: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let (part, plan) = (Arc::clone(&self.part), self.plan.clone());
        let scope = part.scope.clone();
        let rows = futures::stream::once(context::scope(scope, async move { part.read(plan).await })).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema(), rows)))
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
}

/// The piece an optimised plan is, whole, and what it is of; `None` if it was cut, or is not one database's.
pub fn piece(plan: &LogicalPlan) -> Result<Option<(String, LogicalPlan)>> {
    let LogicalPlan::Extension(Extension { node }) = plan else {
        return Ok(None);
    };
    let Some(node) = node.as_any().downcast_ref::<FederatedPlanNode>() else {
        return Ok(None);
    };
    Ok(sole(node.plan())?.map(|name| (name, node.plan().clone())))
}
