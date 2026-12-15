use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::{Int64Array, new_null_array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::error::DataFusionError;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::optimizer::Optimizer;
use datafusion_federation::{FederatedQueryPlanner, FederationOptimizerRule, FederationOptions};
use datafusion_substrait::logical_plan::consumer::from_substrait_plan;
use datafusion_substrait::substrait::proto::Plan;
use futures::StreamExt;
use rmpv::Value;
use serde_json::Value as Json;
use tokio::sync::Semaphore;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use crate::database::{Database, Deleter, Inserter, Updater};
use datafusion::arrow::array::ArrayRef;
use datafusion::common::NullEquality;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::logical_expr::{Join, JoinType, LogicalPlan, LogicalPlanBuilder};
use crate::postgres_transaction::Transactions;
use crate::security::{Reachable, check_logical, check_plan};
use crate::frame::*;

pub const CONTROL_STREAM: i64 = 0;
const STREAM_DATA_MAX_BODY: usize = 512 * 1024;
/// DuckDB's STANDARD_VECTOR_SIZE: the client refuses a row frame larger than this
/// (`n6k_link.cpp`, "rows in one frame"). Not in the protocol doc.
pub const MAX_FRAME_ROWS: usize = 2048;
const PLAN_PREFIX: &str = "PLAN\n";
pub const CROSSING_COMMIT: &str = "COMMIT";
pub const CROSSING_ROLLBACK: &str = "ROLLBACK";
pub const CROSSING_DONE: &str = "DONE";
const SLICE_TYPE: &str = "type.googleapis.com/crossing.Slice";

pub type Outbound = UnboundedSender<Vec<u8>>;

/// An error that ends a link, spelled as DuckDB's `Exception::ExceptionTypeToString`.
#[derive(Debug)]
pub struct LinkError {
    pub exception_type: &'static str,
    pub message: String,
}

impl LinkError {
    pub fn not_implemented(message: impl Into<String>) -> Self {
        Self {
            exception_type: "Not implemented",
            message: message.into(),
        }
    }

    pub fn permission(message: impl Into<String>) -> Self {
        Self {
            exception_type: "Permission",
            message: message.into(),
        }
    }

    pub fn interrupted(message: impl Into<String>) -> Self {
        Self {
            exception_type: "INTERRUPT",
            message: message.into(),
        }
    }

    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self {
            exception_type: "Invalid Input",
            message: message.into(),
        }
    }
}

impl From<DataFusionError> for LinkError {
    fn from(e: DataFusionError) -> Self {
        Self::invalid_input(e.to_string())
    }
}

pub struct PlanFrame {
    pub ends_transaction: bool,
    pub streams: i64,
    pub slices: Vec<i64>,
    pub plan: String,
}

/// `PLAN\n<ends_transaction>\n<streams>\n<slice,...>\n<substrait json>` (crossing's `CrossingPlanFrame`).
pub fn parse_plan_frame(header: &str) -> Result<Option<PlanFrame>, LinkError> {
    let Some(body) = header.strip_prefix(PLAN_PREFIX) else {
        return Ok(None);
    };
    let mut parts = body.splitn(4, '\n');
    let bad = || LinkError::invalid_input("malformed PLAN frame");
    let ends_transaction = parts.next().ok_or_else(bad)? == "1";
    let streams = parts.next().ok_or_else(bad)?.parse().map_err(|_| bad())?;
    let slices = parts
        .next()
        .ok_or_else(bad)?
        .split(',')
        .map(|s| s.parse().map_err(|_| bad()))
        .collect::<Result<_, _>>()?;
    let plan = parts.next().ok_or_else(bad)?.to_owned();
    Ok(Some(PlanFrame {
        ends_transaction,
        streams,
        slices,
        plan,
    }))
}

/// Replace every crossing `Slice` wrapper by its input; refuse any other crossing extension.
pub fn unwrap_slices(node: Json) -> Result<Json, LinkError> {
    match node {
        Json::Object(mut map) => {
            if let Some(Json::Object(single)) = map.get("extensionSingle") {
                let kind = single.get("detail").and_then(|d| d.get("@type")).and_then(Json::as_str);
                if kind == Some(SLICE_TYPE) {
                    let Some(Json::Object(mut single)) = map.remove("extensionSingle") else {
                        unreachable!()
                    };
                    let input = single.remove("input").ok_or_else(|| LinkError::invalid_input("Slice has no input"))?;
                    return unwrap_slices(input);
                }
            }
            if let Some(kind) = map.get("@type").and_then(Json::as_str)
                && kind.contains("crossing.")
            {
                return Err(LinkError::not_implemented(format!("n6k-fusion does not serve {kind} yet")));
            }
            map.into_iter()
                .map(|(k, v)| unwrap_slices(v).map(|v| (k, v)))
                .collect::<Result<_, _>>()
                .map(Json::Object)
        }
        Json::Array(items) => items.into_iter().map(unwrap_slices).collect::<Result<_, _>>().map(Json::Array),
        other => Ok(other),
    }
}

/// The client's deprecated `time`, `timestamp` and `timestampTz` types, all in microseconds, as the
/// types DataFusion reads: it refuses the first and last, and takes `timestamp` for seconds.
fn with_precision(node: &mut Json) {
    match node {
        Json::Object(map) => {
            for (old, new, variation) in [
                ("time", "precisionTime", 1),
                ("timestamp", "precisionTimestamp", 0),
                ("timestampTz", "precisionTimestampTz", 0),
            ] {
                if !map.get(old).is_some_and(|t| t.get("nullability").is_some()) {
                    continue;
                }
                let mut body = map.remove(old).expect("just found");
                body["precision"] = 6.into();
                body["typeVariationReference"] = variation.into();
                map.insert(new.to_owned(), body);
            }
            map.values_mut().for_each(with_precision);
        }
        Json::Array(items) => items.iter_mut().for_each(with_precision),
        _ => {}
    }
}

/// The client sends `x IN (…)` as a mark join on `=`, whose mark is NULL where SQL's `IN` is, and
/// `EXISTS` as one on `IS NOT DISTINCT FROM`. DataFusion's reader takes both for the second kind.
fn null_aware_in(plan: LogicalPlan) -> Result<LogicalPlan, DataFusionError> {
    plan.transform_up_with_subqueries(|node| match node {
        LogicalPlan::Join(join)
            if join.join_type == JoinType::LeftMark
                && join.null_equality == NullEquality::NullEqualsNothing
                && !join.on.is_empty() =>
        {
            let null_aware_value_keys = join.on.len();
            let aware = Join { null_aware: true, null_aware_value_keys, ..join };
            Ok(Transformed::yes(LogicalPlan::Join(aware).recompute_schema()?))
        }
        other => Ok(Transformed::no(other)),
    })?
    .map_data(|plan| plan.transform_up(|node| node.recompute_schema().map(Transformed::yes)).map(|t| t.data))
    .map(|t| t.data)
}

/// Crossing's stream numbering: slice, direction, then the slice's own stream.
pub fn slice_stream(slice: i64, into_far: bool, stream: i64) -> i64 {
    1 + ((((slice << 1) | i64::from(into_far)) << 16) | stream)
}

/// A DataFusion session holding `databases`, each under its name; the first is the default catalog.
fn session(
    databases: &[(String, Arc<dyn Database>)],
    transactions: Option<&Transactions>,
) -> Result<SessionContext, LinkError> {
    let default = &databases[0].0;
    let config = SessionConfig::new()
        .with_default_catalog_and_schema(default, "main")
        .with_batch_size(MAX_FRAME_ROWS)
        .with_option_extension(FederationOptions::default());
    // Federation hands each subplan whose tables share an upstream to that upstream, as one SQL statement.
    // It runs last, after projections fold into scans: federating crossing's raw per-input projections
    // makes DataFusion's unparser alias both sides of a join `derived_projection`.
    let mut rules = Optimizer::new().rules;
    rules.push(Arc::new(FederationOptimizerRule::new()));
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_optimizer_rules(rules)
        .with_query_planner(Arc::new(FederatedQueryPlanner::new()))
        .with_default_features()
        .build();
    let ctx = SessionContext::new_with_state(state);
    for (name, database) in databases {
        let catalog = match ctx.catalog(name) {
            Some(catalog) => catalog,
            None => {
                let catalog = Arc::new(MemoryCatalogProvider::new());
                ctx.register_catalog(name, catalog.clone());
                catalog
            }
        };
        for table in database.tables() {
            let schema = match catalog.schema(&table.schema) {
                Some(schema) => schema,
                None => {
                    let schema = Arc::new(MemorySchemaProvider::new());
                    catalog.register_schema(&table.schema, schema.clone())?;
                    schema
                }
            };
            if let Some(provider) = database.table_provider(&table.schema, &table.name, transactions) {
                schema.register_table(table.name, provider)?;
            }
        }
    }
    Ok(ctx)
}

pub fn stream_data_frames(ns: i64, link: i64, stream: i64, payload: &[u8]) -> Vec<Vec<u8>> {
    let chunks: Vec<&[u8]> = if payload.is_empty() {
        vec![payload]
    } else {
        payload.chunks(STREAM_DATA_MAX_BODY).collect()
    };
    let last = chunks.len() - 1;
    chunks
        .into_iter()
        .enumerate()
        .map(|(i, chunk)| {
            encode(
                vec![
                    ("t", FT_STREAM_DATA.into()),
                    ("ns", ns.into()),
                    ("link", link.into()),
                    ("stream", stream.into()),
                    ("fin", (i == last).into()),
                ],
                chunk,
            )
        })
        .collect()
}

pub fn stream_payload(header: &str, arrow: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + header.len() + arrow.len());
    out.extend_from_slice(&(header.len() as u32).to_le_bytes());
    out.extend_from_slice(header.as_bytes());
    out.extend_from_slice(arrow);
    out
}

pub fn stream_end(ns: i64, link: i64, stream: i64) -> Vec<u8> {
    encode(
        vec![
            ("t", FT_STREAM_END.into()),
            ("ns", ns.into()),
            ("link", link.into()),
            ("stream", stream.into()),
        ],
        &[],
    )
}

pub fn link_end(ns: i64, link: i64, error: Option<&LinkError>) -> Vec<u8> {
    let mut header = vec![("t", FT_LINK_END.into()), ("ns", ns.into()), ("link", link.into())];
    if let Some(error) = error {
        header.push(("exception_type", Value::from(error.exception_type)));
        header.push(("exception_message", Value::from(error.message.as_str())));
    }
    encode(header, &[])
}

/// Crossing names result columns by position.
fn positional(batch: &RecordBatch) -> Result<RecordBatch, LinkError> {
    let fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| f.as_ref().clone().with_name(format!("c{i}")))
        .collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), batch.columns().to_vec())
        .map_err(|e| LinkError::invalid_input(e.to_string()))
}

/// What the client sends on a statement's near → far streams.
pub enum Incoming {
    Data { stream: i64, payload: Vec<u8> },
    End { stream: i64 },
}

/// Whether a stream carries rows near → far (a seam), rather than far → near.
pub fn into_far(stream: i64) -> bool {
    stream > CONTROL_STREAM && ((stream - 1) >> 16) & 1 == 1
}

pub enum Change {
    Insert(Arc<dyn Inserter>),
    Update(Arc<dyn Updater>, Vec<String>),
    Delete(Arc<dyn Deleter>),
}

/// One statement's write, held until COMMIT.
pub struct PendingWrite {
    pub table: String,
    pub change: Change,
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
}

/// What a transaction has written so far; applied at COMMIT, dropped at ROLLBACK.
pub type Pending = Arc<Mutex<Vec<PendingWrite>>>;

/// Hands every pending write to its table, in statement order.
async fn apply(pending: Vec<PendingWrite>) -> Result<(), LinkError> {
    for write in pending {
        let table = write.table;
        let (verb, done) = match write.change {
            Change::Insert(inserter) => (
                "insert into",
                crate::context::blocking(move || inserter.insert(write.schema, write.batches)).await,
            ),
            Change::Update(updater, columns) => (
                "update of",
                crate::context::blocking(move || updater.update(write.schema, write.batches, columns)).await,
            ),
            Change::Delete(deleter) => (
                "delete from",
                crate::context::blocking(move || deleter.delete(write.schema, write.batches)).await,
            ),
        };
        done.map_err(|e| LinkError::invalid_input(e.to_string()))?
            .map_err(|e| LinkError::invalid_input(format!("{verb} {table}: {e}")))?;
    }
    Ok(())
}

/// Python's writes first: a hook that raises rolls Postgres back.
pub async fn commit(pending: Vec<PendingWrite>, transactions: &Transactions) -> Result<(), LinkError> {
    apply(pending).await?;
    Ok(transactions.commit().await?)
}

/// `ERROR\n<type>\n<message>` on control (crossing's `ControlError`).
pub fn control_error(error: &LinkError) -> String {
    format!("ERROR\n{}\n{}", error.exception_type, error.message)
}

#[derive(Clone, Copy, PartialEq)]
enum Verb {
    Insert,
    Update,
    Delete,
}

impl Verb {
    fn name(self) -> &'static str {
        match self {
            Verb::Insert => "insert",
            Verb::Update => "update",
            Verb::Delete => "delete",
        }
    }
}

struct WriteSpec {
    verb: Verb,
    schema: String,
    table: String,
    target_columns: Vec<String>,
    set_columns: Vec<String>,
    /// UPDATE/DELETE: which rows, over `target_columns`; absent for every row.
    condition: Option<Json>,
    /// UPDATE: the new value of each of `set_columns`, over `target_columns`.
    values: Vec<Json>,
}

const WRITE_TYPE: &str = "type.googleapis.com/crossing.Write";
const SEAM_TYPE: &str = "type.googleapis.com/crossing.Seam";

/// The `Write` a statement performs: the relation the root's `Slice` wraps. An INSERT wraps the
/// client's rows (a `Seam`); an UPDATE or DELETE stands alone and names its rows by `condition`.
fn write_of(plan: &Json) -> Result<Option<WriteSpec>, LinkError> {
    let detail_type = |rel: &Json, kind: &str| -> Option<String> {
        rel.get(kind)?.get("detail")?.get("@type")?.as_str().map(str::to_owned)
    };
    let Some(sliced) = plan.pointer("/relations/0/root/input/extensionSingle/input") else {
        return Ok(None);
    };
    let (write, over_rows) = if detail_type(sliced, "extensionSingle").as_deref() == Some(WRITE_TYPE) {
        (&sliced["extensionSingle"], true)
    } else if detail_type(sliced, "extensionLeaf").as_deref() == Some(WRITE_TYPE) {
        (&sliced["extensionLeaf"], false)
    } else {
        return Ok(None);
    };
    let detail = &write["detail"];
    let refuse = |what: &str| Err(LinkError::not_implemented(format!("n6k-fusion does not serve {what} yet")));
    let verb = match detail["verb"].as_i64() {
        Some(1) => Verb::Insert,
        Some(2) => Verb::Update,
        Some(3) => Verb::Delete,
        _ => return refuse("MERGE or CREATE TABLE AS"),
    };
    if detail["merge"].as_bool() == Some(true) || detail["onConflict"].as_i64().unwrap_or(0) != 0 {
        return refuse("ON CONFLICT or MERGE");
    }
    let nonempty = |key: &str| detail[key].as_array().is_some_and(|a| !a.is_empty());
    if nonempty("returning") || nonempty("actions") {
        return refuse("RETURNING");
    }
    if !detail["catalog"].as_str().unwrap_or_default().is_empty() {
        return refuse("writes into another catalog");
    }
    match verb {
        Verb::Insert if nonempty("values") => return refuse("DEFAULT VALUES"),
        Verb::Insert if !over_rows || detail_type(&write["input"], "extensionLeaf").as_deref() != Some(SEAM_TYPE) => {
            return refuse("an INSERT whose rows are not sent by the client");
        }
        Verb::Update | Verb::Delete if over_rows => return refuse("UPDATE … FROM or DELETE … USING"),
        _ => {}
    }
    let strings = |key: &str| -> Vec<String> {
        detail[key]
            .as_array()
            .map(|a| a.iter().filter_map(|v| v.as_str().map(str::to_owned)).collect())
            .unwrap_or_default()
    };
    Ok(Some(WriteSpec {
        verb,
        schema: detail["schema"].as_str().unwrap_or("main").to_owned(),
        table: detail["table"].as_str().unwrap_or_default().to_owned(),
        target_columns: strings("targetColumns"),
        set_columns: strings("setColumns"),
        condition: detail.get("condition").filter(|c| !c.is_null()).cloned(),
        values: detail["values"].as_array().cloned().unwrap_or_default(),
    }))
}

/// Substrait's spelling of an Arrow type, for the tables an UPDATE or DELETE reads.
fn substrait_type(data_type: &DataType) -> Result<Json, LinkError> {
    let kind = match data_type {
        DataType::Boolean => "bool",
        DataType::Int8 => "i8",
        DataType::Int16 => "i16",
        DataType::Int32 => "i32",
        DataType::Int64 => "i64",
        DataType::Float32 => "fp32",
        DataType::Float64 => "fp64",
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string",
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "binary",
        DataType::Date32 => "date",
        other => {
            return Err(LinkError::not_implemented(format!(
                "n6k-fusion does not serve UPDATE or DELETE on {other} columns yet"
            )));
        }
    };
    Ok(serde_json::json!({ kind: { "nullability": "NULLABILITY_NULLABLE" } }))
}

/// `SELECT target_columns..., values... FROM table WHERE condition` as a Substrait plan, keeping the
/// client plan's function extensions so `condition` and `values` resolve.
fn rows_of_write(plan: &Json, catalog: &str, write: &WriteSpec, schema: &SchemaRef) -> Result<Json, LinkError> {
    let types = write
        .target_columns
        .iter()
        .map(|c| {
            let field = schema.field_with_name(c).map_err(|e| LinkError::invalid_input(e.to_string()))?;
            substrait_type(field.data_type())
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut rel = serde_json::json!({
        "read": {
            "baseSchema": {
                "names": write.target_columns,
                "struct": { "types": types, "nullability": "NULLABILITY_REQUIRED" }
            },
            "namedTable": { "names": [catalog, write.schema, write.table] }
        }
    });
    if let Some(condition) = &write.condition {
        rel = serde_json::json!({ "filter": { "input": rel, "condition": condition } });
    }
    if !write.values.is_empty() {
        rel = serde_json::json!({ "project": { "input": rel, "expressions": write.values } });
    }
    let mut names: Vec<String> = write.target_columns.clone();
    names.extend((0..write.values.len()).map(|i| format!("__n6k_value_{i}")));
    let mut synthetic = plan.clone();
    synthetic["relations"] = serde_json::json!([{ "root": { "input": rel, "names": names } }]);
    Ok(synthetic)
}

/// The client's rows for `set_columns`, laid out as `target`: other columns are null.
fn to_target(batch: &RecordBatch, set_columns: &[String], target: &SchemaRef) -> Result<RecordBatch, LinkError> {
    if batch.num_columns() != set_columns.len() {
        return Err(LinkError::invalid_input(format!(
            "{} columns arrived for {} set columns",
            batch.num_columns(),
            set_columns.len()
        )));
    }
    let columns = target
        .fields()
        .iter()
        .map(|field| match set_columns.iter().position(|c| c == field.name()) {
            Some(i) => cast(batch.column(i), field.data_type()).map_err(|e| LinkError::invalid_input(e.to_string())),
            None => Ok(new_null_array(field.data_type(), batch.num_rows())),
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new_with_options(
        Arc::clone(target),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| LinkError::invalid_input(e.to_string()))
}

pub struct Statement {
    pub ns: i64,
    pub link: i64,
    pub catalog: String,
    pub frame: PlanFrame,
    pub database: Arc<dyn Database>,
    /// The other databases open on the socket, which a plan may also name (`catalog_plans`).
    pub others: Vec<(String, Arc<dyn Database>)>,
    /// One per result stream, indexed by the slice's own stream number.
    pub credits: Vec<Arc<Semaphore>>,
    pub incoming: UnboundedReceiver<Incoming>,
    pub pending: Pending,
    pub transactions: Arc<Transactions>,
    /// Set once this statement has sent the link's `LINK_END`.
    pub link_ended: Arc<AtomicBool>,
    pub outbound: Outbound,
}

impl Statement {
    pub async fn run(self) {
        let (ns, link) = (self.ns, self.link);
        let outbound = self.outbound.clone();
        let link_ended = Arc::clone(&self.link_ended);
        let transactions = Arc::clone(&self.transactions);
        if let Err(error) = self.execute().await {
            transactions.roll_back();
            link_ended.store(true, Ordering::SeqCst);
            let _ = outbound.send(link_end(ns, link, Some(&error)));
        }
    }

    fn send(&self, frame: Vec<u8>) -> Result<(), LinkError> {
        self.outbound.send(frame).map_err(|_| LinkError::invalid_input("socket closed"))
    }

    /// `None` for a statement that is all of its client's transaction.
    fn transactions(&self) -> Option<&Transactions> {
        (!self.frame.ends_transaction || !self.transactions.is_empty()).then_some(&self.transactions)
    }

    /// Own database first: the session's default catalog.
    fn databases(&self) -> Vec<(String, Arc<dyn Database>)> {
        let mut all = vec![(self.catalog.clone(), Arc::clone(&self.database))];
        all.extend(self.others.iter().cloned());
        all
    }

    fn reachable(&self) -> Reachable<'_> {
        Reachable {
            catalog: &self.catalog,
            tables: self
                .databases()
                .into_iter()
                .flat_map(|(catalog, database)| {
                    database.tables().into_iter().map(move |t| (catalog.clone(), t.schema, t.name))
                })
                .collect(),
        }
    }
    async fn execute(mut self) -> Result<(), LinkError> {
        let [slice] = self.frame.slices[..] else {
            return Err(LinkError::not_implemented("n6k-fusion serves one slice per statement"));
        };
        let mut json: Json =
            serde_json::from_str(&self.frame.plan).map_err(|e| LinkError::invalid_input(format!("plan: {e}")))?;
        with_precision(&mut json);
        check_plan(&json, &self.reachable())?;
        for k in 1..self.frame.streams {
            self.send(stream_end(self.ns, self.link, slice_stream(slice, false, k)))?;
        }
        match write_of(&json)? {
            Some(write) if write.verb == Verb::Insert => self.insert(slice, write).await?,
            Some(write) => self.change_rows(slice, &json, write).await?,
            None => self.read(slice, json).await?,
        }
        self.end_statement().await
    }

    /// UPDATE or DELETE: read the rows it names, as DataFusion would any plan, then hold their keys
    /// (and, for UPDATE, new values) until COMMIT.
    async fn change_rows(&self, slice: i64, json: &Json, write: WriteSpec) -> Result<(), LinkError> {
        let name = format!("{}.{}", write.schema, write.table);
        let table = self
            .database
            .table(&write.schema, &write.table)
            .ok_or_else(|| LinkError::invalid_input(format!("no table {name}")))?;
        let verb = write.verb.name();
        let change = match write.verb {
            Verb::Update => Change::Update(
                self.database
                    .updater(&write.schema, &write.table)
                    .ok_or_else(|| LinkError::permission(format!("{name} does not take updates")))?,
                write.set_columns.clone(),
            ),
            _ => Change::Delete(
                self.database
                    .deleter(&write.schema, &write.table)
                    .ok_or_else(|| LinkError::permission(format!("{name} does not take deletes")))?,
            ),
        };
        if table.primary_keys.is_empty() {
            return Err(LinkError::not_implemented(format!(
                "n6k-fusion writes rows by primary key, and {name} has no primary key"
            )));
        }
        if write.set_columns.iter().any(|c| table.primary_keys.contains(c)) {
            return Err(LinkError::not_implemented("n6k-fusion does not serve an UPDATE of a primary key yet"));
        }
        let target = Arc::clone(&table.arrow_schema);
        let synthetic = rows_of_write(json, &self.catalog, &write, &target)?;
        check_plan(&synthetic, &self.reachable())?;
        let plan: Plan =
            serde_json::from_value(synthetic).map_err(|e| LinkError::invalid_input(format!("plan: {e}")))?;
        let ctx = session(&self.databases(), self.transactions())?;
        let mut logical = from_substrait_plan(&ctx.state(), &plan).await?;
        check_logical(&logical, &self.reachable())?;
        if let Some(filter) = self.database.write_filter(&write.schema, &write.table, verb) {
            logical = LogicalPlanBuilder::from(logical).filter(filter)?.build()?;
        }
        let found = ctx.execute_logical_plan(logical).await?.collect().await?;

        let field = |c: &String| -> Result<Field, LinkError> {
            target.field_with_name(c).cloned().map_err(|e| LinkError::invalid_input(e.to_string()))
        };
        let mut out_fields: Vec<Field> = table.primary_keys.iter().map(field).collect::<Result<_, _>>()?;
        if write.verb == Verb::Update {
            out_fields.extend(write.set_columns.iter().map(field).collect::<Result<Vec<_>, _>>()?);
        }
        let out_schema = Arc::new(Schema::new(out_fields));
        let invalid = |e: datafusion::arrow::error::ArrowError| LinkError::invalid_input(e.to_string());
        let mut batches = Vec::new();
        let mut count = 0;
        for batch in found.into_iter().filter(|b| b.num_rows() > 0) {
            count += batch.num_rows();
            let old = |c: &str| batch.schema().index_of(c).map(|i| Arc::clone(batch.column(i))).map_err(invalid);
            let new = |c: &String| -> Result<ArrayRef, LinkError> {
                let i = write.set_columns.iter().position(|s| s == c).expect("a set column");
                let value = batch.column_by_name(&format!("__n6k_value_{i}")).ok_or_else(|| {
                    LinkError::invalid_input(format!("no new value for {c}"))
                })?;
                cast(value, field(c)?.data_type()).map_err(invalid)
            };
            if write.verb == Verb::Update {
                let whole = target
                    .fields()
                    .iter()
                    .map(|f| {
                        if write.set_columns.contains(f.name()) { new(f.name()) } else { old(f.name()) }
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let whole = RecordBatch::try_new(Arc::clone(&target), whole).map_err(invalid)?;
                self.database
                    .check_write(&write.schema, &write.table, verb, &[whole])
                    .map_err(LinkError::permission)?;
            }
            let mut columns = table.primary_keys.iter().map(|k| old(k)).collect::<Result<Vec<_>, _>>()?;
            if write.verb == Verb::Update {
                columns.extend(write.set_columns.iter().map(new).collect::<Result<Vec<_>, _>>()?);
            }
            batches.push(RecordBatch::try_new(Arc::clone(&out_schema), columns).map_err(invalid)?);
        }
        if count > 0 {
            self.pending.lock().expect("pending lock poisoned").push(PendingWrite {
                table: name,
                change,
                schema: out_schema,
                batches,
            });
        }
        self.send_count(slice, count).await
    }

    async fn send_count(&self, slice: i64, count: usize) -> Result<(), LinkError> {
        let count_schema = Arc::new(Schema::new(vec![Field::new("c0", DataType::Int64, true)]));
        let count_batch = RecordBatch::try_new(count_schema, vec![Arc::new(Int64Array::from(vec![count as i64]))])
            .map_err(|e| LinkError::invalid_input(e.to_string()))?;
        RowSender::new(self, slice).send(&count_batch).await?;
        self.send(stream_end(self.ns, self.link, slice_stream(slice, false, 0)))
    }

    async fn read(&self, slice: i64, json: Json) -> Result<(), LinkError> {
        let plan: Plan = serde_json::from_value(unwrap_slices(json)?)
            .map_err(|e| LinkError::invalid_input(format!("plan: {e}")))?;
        let ctx = session(&self.databases(), self.transactions())?;
        let logical = from_substrait_plan(&ctx.state(), &plan).await?;
        check_logical(&logical, &self.reachable())?;
        let logical = null_aware_in(logical)?;
        let mut batches = ctx.execute_logical_plan(logical).await?.execute_stream().await?;
        let mut rows = RowSender::new(self, slice);
        while let Some(batch) = batches.next().await {
            rows.send(&positional(&batch?)?).await?;
        }
        self.send(stream_end(self.ns, self.link, slice_stream(slice, false, 0)))
    }

    async fn insert(&mut self, slice: i64, write: WriteSpec) -> Result<(), LinkError> {
        let table = self
            .database
            .table(&write.schema, &write.table)
            .ok_or_else(|| LinkError::invalid_input(format!("no table {}.{}", write.schema, write.table)))?;
        let inserter = self.database.inserter(&write.schema, &write.table).ok_or_else(|| {
            LinkError::permission(format!("{}.{} does not take inserts", write.schema, write.table))
        })?;
        let target = table.arrow_schema;
        let mut arrow: HashMap<i64, Vec<u8>> = HashMap::new();
        let mut open: usize = self.frame.streams as usize;
        while open > 0 {
            match self.incoming.recv().await {
                Some(Incoming::Data { stream, payload }) => {
                    let (_, rows) = split_payload(&payload)?;
                    arrow.entry(stream).or_default().extend_from_slice(rows);
                    self.send(stream_credit(self.ns, self.link, stream, 1))?;
                }
                Some(Incoming::End { stream }) => {
                    if (0..self.frame.streams).any(|k| slice_stream(slice, true, k) == stream) {
                        open -= 1;
                    }
                }
                None => return Err(LinkError::invalid_input("link closed before its rows ended")),
            }
        }
        let mut batches = Vec::new();
        for bytes in arrow.into_values().filter(|b| !b.is_empty()) {
            let reader = StreamReader::try_new(std::io::Cursor::new(bytes), None)
                .map_err(|e| LinkError::invalid_input(e.to_string()))?;
            for batch in reader {
                let batch = batch.map_err(|e| LinkError::invalid_input(e.to_string()))?;
                batches.push(to_target(&batch, &write.set_columns, &target)?);
            }
        }
        self.database
            .check_write(&write.schema, &write.table, "insert", &batches)
            .map_err(LinkError::permission)?;
        let count: usize = batches.iter().map(RecordBatch::num_rows).sum();
        self.pending.lock().expect("pending lock poisoned").push(PendingWrite {
            table: format!("{}.{}", write.schema, write.table),
            change: Change::Insert(inserter),
            schema: target,
            batches,
        });
        self.send_count(slice, count).await?;
        for k in 0..self.frame.streams {
            self.send(stream_end(self.ns, self.link, slice_stream(slice, true, k)))?;
        }
        Ok(())
    }

    /// Inside a transaction, `DONE` on control; a statement that ends its transaction commits it here.
    async fn end_statement(self) -> Result<(), LinkError> {
        if !self.frame.ends_transaction {
            for frame in stream_data_frames(self.ns, self.link, CONTROL_STREAM, &stream_payload(CROSSING_DONE, &[])) {
                self.send(frame)?;
            }
            return Ok(());
        }
        let pending = std::mem::take(&mut *self.pending.lock().expect("pending lock poisoned"));
        commit(pending, &self.transactions).await?;
        self.link_ended.store(true, Ordering::SeqCst);
        self.send(stream_end(self.ns, self.link, CONTROL_STREAM))?;
        self.send(link_end(self.ns, self.link, None))
    }
}

/// Rows far → near on a slice's first result stream, one frame per at most MAX_FRAME_ROWS rows,
/// each taking a credit.
struct RowSender<'a> {
    statement: &'a Statement,
    stream: i64,
    writer: Option<StreamWriter<Vec<u8>>>,
    sequence: i64,
}

impl<'a> RowSender<'a> {
    fn new(statement: &'a Statement, slice: i64) -> Self {
        Self {
            statement,
            stream: slice_stream(slice, false, 0),
            writer: None,
            sequence: 0,
        }
    }

    async fn send(&mut self, batch: &RecordBatch) -> Result<(), LinkError> {
        let statement = self.statement;
        for offset in (0..batch.num_rows()).step_by(MAX_FRAME_ROWS) {
            let rows = batch.slice(offset, MAX_FRAME_ROWS.min(batch.num_rows() - offset));
            let writer = match self.writer.as_mut() {
                Some(writer) => writer,
                None => self.writer.insert(
                    StreamWriter::try_new(Vec::new(), &rows.schema())
                        .map_err(|e| LinkError::invalid_input(e.to_string()))?,
                ),
            };
            writer.write(&rows).map_err(|e| LinkError::invalid_input(e.to_string()))?;
            let arrow = std::mem::take(writer.get_mut());
            let sequence = self.sequence;
            let header = format!("{sequence} {sequence} {sequence} {}", arrow.len());
            statement.credits[0]
                .acquire()
                .await
                .map_err(|_| LinkError::invalid_input("link ended"))?
                .forget();
            for frame in stream_data_frames(statement.ns, statement.link, self.stream, &stream_payload(&header, &arrow)) {
                statement.send(frame)?;
            }
            self.sequence += 1;
        }
        Ok(())
    }
}

/// A stream frame's `(header, Arrow IPC)`.
pub fn split_payload(payload: &[u8]) -> Result<(&str, &[u8]), LinkError> {
    let bad = || LinkError::invalid_input("malformed stream frame");
    let length = u32::from_le_bytes(payload.get(..4).ok_or_else(bad)?.try_into().map_err(|_| bad())?) as usize;
    let header = std::str::from_utf8(payload.get(4..4 + length).ok_or_else(bad)?).map_err(|_| bad())?;
    Ok((header, &payload[4 + length..]))
}

pub fn stream_credit(ns: i64, link: i64, stream: i64, n: i64) -> Vec<u8> {
    encode(
        vec![
            ("t", FT_STREAM_CREDIT.into()),
            ("ns", ns.into()),
            ("link", link.into()),
            ("stream", stream.into()),
            ("n", n.into()),
        ],
        &[],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_plan_frame() {
        let frame = parse_plan_frame("PLAN\n1\n11\n0\n{\"a\":1}").unwrap().unwrap();
        assert!(frame.ends_transaction);
        assert_eq!((frame.streams, frame.slices, frame.plan.as_str()), (11, vec![0], "{\"a\":1}"));
        assert!(parse_plan_frame("COMMIT").unwrap().is_none());
    }

    #[test]
    fn stream_numbering_matches_crossing() {
        assert_eq!(slice_stream(0, false, 0), 1);
        assert_eq!(slice_stream(0, false, 10), 11);
        assert_eq!(slice_stream(0, true, 0), 65537);
    }

    #[test]
    fn unwraps_every_captured_read_plan() {
        for name in ["scan", "project_filter", "limit_sort", "agg", "join", "in_like_case", "window", "union", "near_join"] {
            let path = format!("{}/../../tests/fixtures/plans/{name}.json", env!("CARGO_MANIFEST_DIR"));
            let json: Json = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
            let unwrapped = unwrap_slices(json).unwrap();
            assert!(!unwrapped.to_string().contains("crossing."), "{name}");
            serde_json::from_value::<Plan>(unwrapped).unwrap_or_else(|e| panic!("{name}: {e}"));
        }
    }

    #[test]
    fn refuses_writes_and_ctes() {
        for name in ["insert", "update", "cte"] {
            let path = format!("{}/../../tests/fixtures/plans/{name}.json", env!("CARGO_MANIFEST_DIR"));
            let json: Json = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
            let error = unwrap_slices(json).unwrap_err();
            assert_eq!(error.exception_type, "Not implemented", "{name}");
        }
    }
}
