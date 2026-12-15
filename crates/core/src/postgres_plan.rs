//! Runs the parts of a plan whose tables are all one Postgres database's as one statement there.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, Extension, LogicalPlan, Subquery, TableSource, TableType};
use datafusion::optimizer::{Optimizer, OptimizerConfig, OptimizerRule};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PhysicalExpr, PlanProperties,
};
use datafusion_federation::{FederatedPlanNode, FederatedTableSource, FederationPlanner, FederationProvider};

use crate::postgres_sql::to_sql;
use crate::postgres_transaction::{Connector, Transaction, stream};
use crate::postgres_types::Tables;

pub struct Upstream {
    pub connector: Arc<Connector>,
    /// The client transaction's, if statements are to run in one.
    pub transaction: Option<Arc<Transaction>>,
    pub tables: Arc<Tables>,
    /// Names the served database: only its own tables may share a statement.
    pub database: String,
}

impl fmt::Debug for Upstream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.database)
    }
}

#[derive(Debug)]
pub struct PostgresTable {
    pub upstream: Arc<Upstream>,
    pub schema: SchemaRef,
    /// The rows the client may know of; `None` for all.
    pub visible: Option<Expr>,
}

impl TableSource for PostgresTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }
}

impl FederatedTableSource for PostgresTable {
    fn federation_provider(&self) -> Arc<dyn FederationProvider> {
        Arc::new(Federation(Arc::clone(&self.upstream)))
    }
}

struct Federation(Arc<Upstream>);

impl FederationProvider for Federation {
    fn name(&self) -> &str {
        "postgres"
    }

    fn compute_context(&self) -> Option<String> {
        Some(self.0.database.clone())
    }

    fn optimizer(&self) -> Option<Arc<Optimizer>> {
        Some(Arc::new(Optimizer::with_rules(vec![Arc::new(Federate(Arc::clone(&self.0)))])))
    }
}

#[derive(Debug)]
struct Federate(Arc<Upstream>);

impl OptimizerRule for Federate {
    fn name(&self) -> &str {
        "federate_to_postgres"
    }

    fn rewrite(&self, plan: LogicalPlan, _config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        self.federate(plan).map(Transformed::yes)
    }
}

impl Federate {
    /// The largest parts of `plan` that can be written for Postgres run there; DataFusion does the rest.
    fn federate(&self, plan: LogicalPlan) -> Result<LogicalPlan> {
        if matches!(&plan, LogicalPlan::Extension(Extension { node }) if node.name() == "Federated") {
            return Ok(plan);
        }
        match to_sql(&plan, &self.0.tables) {
            Ok(_) => {
                let node = FederatedPlanNode::new(plan, Arc::new(Planner(Arc::clone(&self.0))));
                Ok(LogicalPlan::Extension(Extension { node: Arc::new(node) }))
            }
            Err(refusal) if matches!(plan, LogicalPlan::TableScan(_)) => Err(refusal),
            Err(_) => {
                let inputs = plan.inputs().into_iter().cloned().map(|i| self.federate(i)).collect::<Result<_>>()?;
                let exprs = plan.expressions().into_iter().map(|e| self.subqueries(e)).collect::<Result<_>>()?;
                plan.with_new_exprs(exprs, inputs)
            }
        }
    }

    fn subqueries(&self, expr: Expr) -> Result<Expr> {
        expr.transform(|e| match e {
            Expr::ScalarSubquery(subquery) => {
                let plan = Arc::new(self.federate(subquery.subquery.as_ref().clone())?);
                Ok(Transformed::yes(Expr::ScalarSubquery(Subquery { subquery: plan, ..subquery })))
            }
            other => Ok(Transformed::no(other)),
        })
        .map(|t| t.data)
    }
}

struct Planner(Arc<Upstream>);

#[async_trait]
impl FederationPlanner for Planner {
    async fn plan_federation(&self, node: &FederatedPlanNode, _: &dyn Session) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = Arc::new(node.plan().schema().as_arrow().clone());
        Ok(Arc::new(PostgresExec {
            sql: to_sql(node.plan(), &self.0.tables)?,
            upstream: Arc::clone(&self.0),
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
struct PostgresExec {
    upstream: Arc<Upstream>,
    sql: String,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for PostgresExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PostgresExec: {}", self.sql)
    }
}

impl ExecutionPlan for PostgresExec {
    fn name(&self) -> &str {
        "PostgresExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() { Ok(self) } else { Err(DataFusionError::Internal("PostgresExec is a leaf".to_owned())) }
    }

    fn execute(&self, _partition: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let schema = self.schema();
        let Upstream { connector, transaction, tables, .. } = &*self.upstream;
        let rows = stream(connector, transaction.as_ref(), self.sql.clone(), Arc::clone(&schema), Arc::clone(tables));
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)))
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
}
