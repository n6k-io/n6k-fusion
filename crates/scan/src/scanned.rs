//! A provider of a source that only scans.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::error::Result as DataFusionResult;
use datafusion::execution::{FunctionRegistry, SessionState, SessionStateBuilder};
use datafusion::logical_expr::Expr;
use datafusion::optimizer::Optimizer;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_common::context;
use n6k_fusion_common::types::{Columns, Type, UNSUPPORTED_NAME};
use n6k_fusion_protocol::limits::DatabaseLimits;
use n6k_fusion_protocol::plan::RELATIONS;
use n6k_fusion_protocol::provider::{
    self, Change, Commits, Context, Error, ErrorKind, GrantSpec, Problems, Provider, ROW_ID, RpcSignature, Supported,
    Supports, Table, Transaction, Unbound, Unservable, Written,
};
use n6k_fusion_protocol::substrait::proto;

use crate::as_duckdb;
use crate::calls;
use crate::checked::{Checked, quotient};
use crate::error::said;
use crate::fence;
use crate::grants::Grants;
use crate::memory::{Refused, runtime_noting};
use crate::pause::Pauses;
use crate::reader::{self, Reader};
use crate::table::{RowIds, Tables};
use crate::unnest::unnest;
use crate::windows::CountWindows;
use crate::write::{self, Rows, Statement};

/// How many rows DataFusion works on at a time.
const BATCH_ROWS: usize = 2048;

pub enum ScannedRows {
    Held {
        batches: Vec<RecordBatch>,
        /// The source holds them for all clients: they count against none.
        shared: bool,
    },
    /// As they come. What gives them counts those it holds.
    Stream(BoxStream<'static, Result<RecordBatch, Error>>),
}

impl From<Vec<RecordBatch>> for ScannedRows {
    fn from(batches: Vec<RecordBatch>) -> Self {
        Self::Held { batches, shared: false }
    }
}

#[derive(Clone, Debug)]
pub struct SourceTable {
    pub schema: String,
    pub name: String,
    pub columns: Columns,
    pub primary_keys: Vec<String>,
    pub unique_keys: Vec<Vec<String>>,
    /// Whether a client may name its rows by a number given to each primary key: `can_have_row_ids`.
    pub row_ids: bool,
    /// Those the source has a hook for, and `select`.
    pub verbs: Vec<String>,
    /// Whether reading a row can fail for a value it holds: then the source is told which rows the client may see.
    pub reading_can_fail: bool,
    pub comment: Option<String>,
}

pub fn can_have_row_ids(primary_keys: &[String], columns: &Columns) -> bool {
    !primary_keys.is_empty() && !columns.iter().any(|column| column.name.eq_ignore_ascii_case(ROW_ID))
}

impl SourceTable {
    fn served(&self) -> Table {
        Table {
            catalog: None,
            schema: self.schema.clone(),
            name: self.name.clone(),
            columns: Arc::clone(self.columns.arrow()),
            primary_keys: self.primary_keys.clone(),
            unique_keys: self.unique_keys.clone(),
            row_ids: self.row_ids,
            verbs: self.verbs.clone(),
            reading_can_fail: self.reading_can_fail,
            refused: Vec::new(),
            comment: self.comment.clone(),
            column_comments: BTreeMap::new(),
        }
    }

    /// Its columns, and `ROW_ID` if it has one.
    pub(crate) fn readable(&self) -> SchemaRef {
        if !self.row_ids {
            return Arc::clone(self.columns.arrow());
        }
        let mut fields = self.columns.arrow().fields().to_vec();
        fields.push(Arc::new(Field::new(ROW_ID, DataType::Int64, true)));
        Arc::new(Schema::new(fields))
    }
}

/// Called at COMMIT with every row a statement inserted into the table, in the table's schema; blocking. An error fails
/// the commit.
pub trait Inserter: Send + Sync {
    fn insert(&self, schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String>;
}

/// Called at COMMIT with a statement's updated rows: the primary key columns, then the `columns` it set, with their new
/// values; blocking. An error fails the commit.
pub trait Updater: Send + Sync {
    fn update(&self, rows: SchemaRef, batches: Vec<RecordBatch>, columns: Vec<String>) -> Result<(), String>;
}

/// Called at COMMIT with the primary keys of a statement's deleted rows; blocking. An error fails the commit.
pub trait Deleter: Send + Sync {
    fn delete(&self, keys: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String>;
}

/// Called at COMMIT with everything one statement changes: `inserts` as an `Inserter` gets them, `updates` as an
/// `Updater`, `deletes` as a `Deleter`; any may hold no rows. Blocking. An error fails the commit, and must leave nothing
/// changed.
pub trait Merger: Send + Sync {
    fn merge(&self, inserts: Rows, updates: Rows, columns: Vec<String>, deletes: Rows) -> Result<(), String>;
}

/// An RPC's rows, some at a time, as they are asked for. Dropped, it stops the function.
pub type Answer = BoxStream<'static, Result<Vec<RecordBatch>, Error>>;

/// Called with the arguments a client passed, by parameter name. Those left out are absent, so the function's own
/// defaults apply. Its rows are of the schema it gives.
#[async_trait]
pub trait RpcFunction: Send + Sync {
    async fn call(&self, args: Vec<(String, rmpv::Value)>) -> Result<(SchemaRef, Answer), String>;
}

#[derive(Clone)]
pub struct Rpc {
    pub signature: RpcSignature,
    pub function: Arc<dyn RpcFunction>,
}

#[async_trait]
pub trait Source: Send + Sync + 'static {
    fn tables(&self) -> Vec<SourceTable>;

    /// `columns` of a table's rows, in that order. `filters` may be used to read less: every row is filtered again.
    /// `visible`, over the table's columns, is the rows the client may see: a source whose reading of a row can fail
    /// (`SourceTable::reading_can_fail`) fails on no other.
    async fn scan(
        &self,
        schema: &str,
        table: &str,
        columns: &[String],
        filters: &[Expr],
        visible: Option<&Expr>,
    ) -> Result<ScannedRows, Error>;

    fn inserter(&self, _schema: &str, _table: &str) -> Option<Arc<dyn Inserter>> {
        None
    }

    fn updater(&self, _schema: &str, _table: &str) -> Option<Arc<dyn Updater>> {
        None
    }

    fn deleter(&self, _schema: &str, _table: &str) -> Option<Arc<dyn Deleter>> {
        None
    }

    /// For statements that change rows in more than one way.
    fn merger(&self, _schema: &str, _table: &str) -> Option<Arc<dyn Merger>> {
        None
    }

    fn rpcs(&self) -> Vec<Rpc> {
        Vec::new()
    }

    /// What it has that cannot be served, and why.
    fn unservable(&self) -> Vec<Unservable> {
        Vec::new()
    }
}

struct Shared {
    source: Arc<dyn Source>,
    grants: RwLock<Arc<Grants>>,
    /// Those of every transaction begun on it, where set; otherwise each has its own.
    row_ids: Option<Arc<RowIds>>,
}

/// A source, of which nothing is granted until `set_grants`.
#[derive(Clone)]
pub struct Scanned {
    shared: Arc<Shared>,
    context: Arc<Context>,
}

impl Scanned {
    pub fn new(source: Arc<dyn Source>) -> Self {
        let shared = Shared { source, grants: RwLock::default(), row_ids: None };
        Self { shared: Arc::new(shared), context: Arc::default() }
    }

    /// Over `source`, whose transactions give its rows the ids of `row_ids`.
    pub fn numbered(source: Arc<dyn Source>, row_ids: Arc<RowIds>) -> Self {
        let shared = Shared { source, grants: RwLock::default(), row_ids: Some(row_ids) };
        Self { shared: Arc::new(shared), context: Arc::default() }
    }

    /// Whatever is granted.
    fn served(&self) -> Vec<Table> {
        self.shared.source.tables().iter().map(SourceTable::served).collect()
    }

    fn signatures(&self) -> Vec<RpcSignature> {
        self.shared.source.rpcs().into_iter().map(|rpc| rpc.signature).collect()
    }

    fn grants(&self) -> Arc<Grants> {
        Arc::clone(&self.shared.grants.read().expect("grants lock poisoned"))
    }

    /// As `set_grants`, of one in place of what clients knew as `before`.
    pub fn set_grants_after(&self, grants: Vec<GrantSpec>, before: &[Table]) -> Problems {
        let unservable = self.shared.source.unservable();
        let (grants, problems) = Grants::new(&self.served(), &self.signatures(), &unservable, grants, before);
        *self.shared.grants.write().expect("grants lock poisoned") = Arc::new(grants);
        problems
    }
}

#[async_trait]
impl Provider for Scanned {
    fn tables(&self) -> Vec<Table> {
        self.grants().shown(self.served())
    }

    fn unservable(&self) -> Vec<Unservable> {
        self.shared.source.unservable().into_iter().chain(self.grants().unservable()).collect()
    }

    async fn set_grants(&self, grants: Vec<GrantSpec>) -> Result<Problems, Error> {
        Ok(self.set_grants_after(grants, &self.tables()))
    }

    fn rpcs(&self) -> Vec<RpcSignature> {
        self.grants().callable(self.signatures())
    }

    async fn supports(&self, asked: &Supports) -> Supported {
        supports(asked)
    }

    fn commits(&self) -> Commits {
        Commits::Alone
    }

    fn limits(&self) -> Vec<Arc<DatabaseLimits>> {
        Vec::new()
    }

    fn bind(&self, context: &Context) -> Result<Option<Arc<dyn Provider>>, Unbound> {
        self.grants().bound(context)?;
        Ok(Some(Arc::new(Self { shared: Arc::clone(&self.shared), context: Arc::new(context.clone()) })))
    }

    async fn reopened(&self) -> Result<Option<(Arc<dyn Provider>, Problems)>, Error> {
        Ok(None)
    }

    async fn begin(&self, _: bool) -> Result<Box<dyn Transaction>, Error> {
        let row_ids = self.shared.row_ids.clone().unwrap_or_default();
        Ok(Box::new(Held { of: self.clone(), row_ids, statements: Vec::new() }))
    }
}

/// What it writes is held until COMMIT.
struct Held {
    of: Scanned,
    row_ids: Arc<RowIds>,
    statements: Vec<Statement>,
}

impl Held {
    fn tables(&self) -> Result<Tables, Error> {
        let grants = self.of.grants().bound(&self.of.context);
        let grants = grants.map_err(|unbound| Error::new(ErrorKind::Permission, unbound.told))?;
        Ok(Tables::new(Arc::clone(&self.of.shared.source), grants, Arc::clone(&self.row_ids)))
    }
}

#[async_trait]
impl Transaction for Held {
    async fn read(&mut self, plan: proto::Plan) -> Result<provider::Rows, Error> {
        rows(plan, &self.tables()?).await.map_err(said)
    }

    async fn write(&mut self, change: Change) -> Result<Written, Error> {
        let tables = self.tables()?;
        write::write(&*self.of.shared.source, &tables, &mut self.statements, change).await
    }

    async fn call(
        &mut self,
        schema: &str,
        name: &str,
        args: Vec<(String, rmpv::Value)>,
    ) -> Result<provider::Rows, Error> {
        let rpcs = self.of.shared.source.rpcs().into_iter();
        let mut rpcs = rpcs.filter(|_| self.of.grants().calls(schema, name));
        let rpc = rpcs.find(|rpc| (rpc.signature.schema.as_str(), rpc.signature.name.as_str()) == (schema, name));
        let rpc = rpc.ok_or_else(|| Error::refused(format!("the function {schema}.{name}")))?;
        let (schema, answer) = rpc.function.call(args).await.map_err(Error::invalid)?;
        let batches = answer.map_ok(|batches| futures::stream::iter(batches.into_iter().map(Ok)));
        Ok(provider::Rows { schema, batches: batches.try_flatten().boxed() })
    }

    async fn commit(self: Box<Self>) -> Result<(), Error> {
        for statement in self.statements {
            let applied = context::blocking(move || statement.apply()).await;
            applied.map_err(|error| Error::new(ErrorKind::Internal, error.to_string()))??;
        }
        Ok(())
    }

    async fn rollback(self: Box<Self>) {}
}

fn has_relation(name: &str) -> bool {
    const OWN: [&str; 4] = ["crossing.PositionalJoin", "crossing.AsOfJoin", "crossing.Sample", "crossing.Pivot"];
    RELATIONS.contains(&name) || OWN.contains(&name)
}

/// Of what a plan may use, that which runs here.
pub fn supports(asked: &Supports) -> Supported {
    // Such a column is held as its text: what it may be given to is checked where it is.
    let known = |name: &String| name == UNSUPPORTED_NAME || name.parse::<Type>().is_ok();
    Supported {
        relations: asked.relations.iter().map(|name| has_relation(name)).collect(),
        functions: asked.functions.iter().map(|name| calls::has(name)).collect(),
        types: asked.types.iter().map(known).collect(),
    }
}

/// The rows of `plan`, over the tables of `source` that `grants`, which are bound, show.
pub async fn run(
    plan: proto::Plan,
    source: Arc<dyn Source>,
    grants: Grants,
    row_ids: Arc<RowIds>,
) -> Result<provider::Rows, Error> {
    rows(plan, &Tables::new(source, grants, row_ids)).await.map_err(said)
}

pub(crate) async fn rows(plan: proto::Plan, tables: &Tables) -> DataFusionResult<provider::Rows> {
    let refused = Refused::default();
    let rows = rows_noting(plan, tables, &refused).await;
    rows.map_err(|error| refused.explain(error))
}

async fn rows_noting(plan: proto::Plan, tables: &Tables, refused: &Refused) -> DataFusionResult<provider::Rows> {
    let state = state_noting(refused)?;
    let extensions = reader::extensions(&plan.extensions)?;
    let root = reader::root(plan)?;
    let logical = Reader::new(&extensions, &state, tables).relation(&root).await?;
    let context = SessionContext::new_with_state(state.clone());
    let rows = context.execute_logical_plan(logical).await?.execute_stream().await?;
    let refused = refused.clone();
    let told = move |error| said(refused.explain(error));
    let schema = rows.schema();
    if root.names.is_empty() || schema.fields().iter().map(|field| field.name()).eq(&root.names) {
        return Ok(provider::Rows { schema, batches: rows.map_err(told).boxed() });
    }
    let fields = schema.fields().iter().zip(root.names);
    let fields: Vec<Field> = fields.map(|(field, name)| field.as_ref().clone().with_name(name)).collect();
    let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    let given = Arc::clone(&schema);
    let batches = rows.map(move |batch| {
        let batch = batch?;
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        Ok(RecordBatch::try_new_with_options(Arc::clone(&given), batch.columns().to_vec(), &options)?)
    });
    Ok(provider::Rows { schema, batches: batches.map_err(told).boxed() })
}

/// As many as the client whose work runs here may have side by side.
pub(crate) fn in_parts(config: SessionConfig) -> SessionConfig {
    match context::current().and_then(|scope| scope.query_cores) {
        Some(parts) => config.with_target_partitions(parts.get()),
        None => config,
    }
}

/// DataFusion, made to mean what a plan does.
pub fn state() -> DataFusionResult<SessionState> {
    state_noting(&Refused::default())
}

fn state_noting(refused: &Refused) -> DataFusionResult<SessionState> {
    let config = SessionConfig::new().with_batch_size(BATCH_ROWS).with_round_robin_repartition(false);
    let config = in_parts(config);
    let mut rules = Optimizer::new().rules;
    rules.push(Arc::new(Checked));
    let mut state = SessionStateBuilder::new()
        .with_config(config)
        .with_optimizer_rules(rules)
        .with_query_planner(Arc::new(fence::Planner))
        .with_default_features()
        .with_runtime_env(runtime_noting(refused)?)
        .with_physical_optimizer_rule(Arc::new(CountWindows(context::memory())))
        .with_physical_optimizer_rule(Arc::new(Pauses::default()))
        .build();
    state.register_udf(Arc::new(quotient()))?;
    state.register_udf(Arc::new(unnest()))?;
    for function in as_duckdb::functions() {
        state.register_udf(Arc::new(function))?;
    }
    Ok(state)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::physical_plan::displayable;
    use n6k_fusion_common::context::Scope;

    use super::*;

    #[test]
    fn query_is_split_into_as_many_parts_as_its_client_may_have() {
        let joined = async |query_cores: Option<usize>| {
            let query_cores = query_cores.map(|cores| cores.try_into().unwrap());
            let of_client = Scope { query_cores, ..Scope::default() };
            let plan = context::scope(of_client, async {
                let on = SessionContext::new_with_state(state().unwrap());
                let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..3));
                let rows = RecordBatch::try_from_iter([("id", ids)]).unwrap();
                on.register_batch("a", rows.clone()).unwrap();
                on.register_batch("b", rows).unwrap();
                on.sql("SELECT id, count(*) FROM (SELECT id FROM a UNION ALL SELECT id FROM b) GROUP BY id")
                    .await
                    .unwrap()
                    .create_physical_plan()
                    .await
                    .unwrap()
            });
            displayable(plan.await.as_ref()).indent(false).to_string()
        };
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        runtime.block_on(async {
            assert!(joined(Some(3)).await.contains("Hash([id@0], 3)"), "{}", joined(Some(3)).await);
            assert!(!joined(Some(1)).await.contains("Hash("), "{}", joined(Some(1)).await);
            assert_eq!(state().unwrap().config().target_partitions(), SessionConfig::new().target_partitions());
        });
    }
}
