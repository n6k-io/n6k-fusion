use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::memory::{MemTable, MemorySchemaProvider};
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::TableType;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_substrait::logical_plan::consumer::from_substrait_plan;
use datafusion_substrait::substrait::proto::Plan;
use futures::StreamExt;
use rmpv::Value;
use serde_json::Value as Json;
use tokio::sync::Semaphore;
use tokio::sync::mpsc::UnboundedSender;

use crate::catalog::{Source, Table};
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

/// Crossing's stream numbering: slice, direction, then the slice's own stream.
pub fn slice_stream(slice: i64, into_far: bool, stream: i64) -> i64 {
    1 + ((((slice << 1) | i64::from(into_far)) << 16) | stream)
}

struct SourceTable {
    schema: SchemaRef,
    source: Arc<dyn Source>,
}

impl std::fmt::Debug for SourceTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SourceTable").field("schema", &self.schema).finish_non_exhaustive()
    }
}

#[async_trait]
impl TableProvider for SourceTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let source = Arc::clone(&self.source);
        let batches = tokio::task::spawn_blocking(move || source.batches())
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .map_err(DataFusionError::Execution)?;
        MemTable::try_new(Arc::clone(&self.schema), vec![batches])?
            .scan(state, projection, filters, limit)
            .await
    }
}

pub struct TableSnapshot {
    pub schema: String,
    pub name: String,
    pub arrow_schema: SchemaRef,
    pub source: Arc<dyn Source>,
}

impl TableSnapshot {
    pub fn of(schema: &str, name: &str, table: &Table) -> Self {
        Self {
            schema: schema.to_owned(),
            name: name.to_owned(),
            arrow_schema: Arc::clone(&table.schema),
            source: Arc::clone(&table.source),
        }
    }
}

fn session(catalog: &str, tables: Vec<TableSnapshot>) -> Result<SessionContext, LinkError> {
    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_default_catalog_and_schema(catalog, "main")
            .with_batch_size(MAX_FRAME_ROWS),
    );
    let df_catalog = ctx
        .catalog(catalog)
        .ok_or_else(|| LinkError::invalid_input(format!("catalog {catalog} was not created")))?;
    for table in tables {
        let schema = match df_catalog.schema(&table.schema) {
            Some(schema) => schema,
            None => {
                let schema = Arc::new(MemorySchemaProvider::new());
                df_catalog.register_schema(&table.schema, schema.clone())?;
                schema
            }
        };
        schema.register_table(
            table.name,
            Arc::new(SourceTable {
                schema: table.arrow_schema,
                source: table.source,
            }),
        )?;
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

pub struct Statement {
    pub ns: i64,
    pub link: i64,
    pub catalog: String,
    pub frame: PlanFrame,
    pub tables: Vec<TableSnapshot>,
    /// One per result stream, indexed by the slice's own stream number.
    pub credits: Vec<Arc<Semaphore>>,
    pub outbound: Outbound,
}

impl Statement {
    pub async fn run(self) {
        let (ns, link) = (self.ns, self.link);
        let outbound = self.outbound.clone();
        if let Err(error) = self.execute().await {
            let _ = outbound.send(link_end(ns, link, Some(&error)));
        }
    }

    async fn execute(self) -> Result<(), LinkError> {
        if !self.frame.ends_transaction {
            return Err(LinkError::not_implemented("n6k-fusion does not serve transactions yet"));
        }
        let [slice] = self.frame.slices[..] else {
            return Err(LinkError::not_implemented("n6k-fusion serves one slice per statement"));
        };
        let json: Json =
            serde_json::from_str(&self.frame.plan).map_err(|e| LinkError::invalid_input(format!("plan: {e}")))?;
        let plan: Plan = serde_json::from_value(unwrap_slices(json)?)
            .map_err(|e| LinkError::invalid_input(format!("plan: {e}")))?;
        let ctx = session(&self.catalog, self.tables)?;
        let logical = from_substrait_plan(&ctx.state(), &plan).await?;
        let mut batches = ctx.execute_logical_plan(logical).await?.execute_stream().await?;

        let send = |frame: Vec<u8>| self.outbound.send(frame).map_err(|_| LinkError::invalid_input("socket closed"));
        for k in 1..self.frame.streams {
            send(stream_end(self.ns, self.link, slice_stream(slice, false, k)))?;
        }
        let rows_stream = slice_stream(slice, false, 0);
        let credits = &self.credits[0];
        let mut writer: Option<StreamWriter<Vec<u8>>> = None;
        let mut sequence: i64 = 0;
        while let Some(batch) = batches.next().await {
            let batch = positional(&batch?)?;
            for offset in (0..batch.num_rows()).step_by(MAX_FRAME_ROWS) {
                let rows = batch.slice(offset, MAX_FRAME_ROWS.min(batch.num_rows() - offset));
                let writer = match writer.as_mut() {
                    Some(writer) => writer,
                    None => writer.insert(
                        StreamWriter::try_new(Vec::new(), &rows.schema())
                            .map_err(|e| LinkError::invalid_input(e.to_string()))?,
                    ),
                };
                writer.write(&rows).map_err(|e| LinkError::invalid_input(e.to_string()))?;
                let arrow = std::mem::take(writer.get_mut());
                let header = format!("{sequence} {sequence} {sequence} {}", arrow.len());
                credits
                    .acquire()
                    .await
                    .map_err(|_| LinkError::invalid_input("link ended"))?
                    .forget();
                for frame in stream_data_frames(self.ns, self.link, rows_stream, &stream_payload(&header, &arrow)) {
                    send(frame)?;
                }
                sequence += 1;
            }
        }
        send(stream_end(self.ns, self.link, rows_stream))?;
        send(stream_end(self.ns, self.link, CONTROL_STREAM))?;
        send(link_end(self.ns, self.link, None))?;
        Ok(())
    }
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
