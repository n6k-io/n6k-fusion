//! A remote's RPCs.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::buffer::Buffer;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::ipc::reader::StreamDecoder;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::DataFusionError;
use futures::{StreamExt, stream};
use n6k_fusion_core::database::{Answer, Param, RpcFunction};
use n6k_fusion_crossing::frame::{Header, OP_RPC_SCALAR};
use rmpv::Value;

use crate::client::{Lent, Remote, RemoteError, Reply};

/// Those of a row of a `TABLES_LIST`'s `table_functions`, or why it cannot be served.
pub fn params(row: &Header) -> Result<Vec<Param>, String> {
    let overloads = row.get("overloads").and_then(Value::as_array).map(Vec::as_slice).unwrap_or_default();
    let [overload] = overloads else {
        return Err(format!("it has {} signatures, and one is served", overloads.len()));
    };
    let overload = Header::of(overload.as_map().cloned().unwrap_or_default());
    let params = overload.get("params").and_then(Value::as_array).into_iter().flatten();
    params
        .map(|param| {
            let param = Header::of(param.as_map().cloned().unwrap_or_default());
            match param.str("kind") {
                Some("standard" | "positional_only") => Ok(Param {
                    name: param.str("name").unwrap_or_default().to_owned(),
                    type_name: param.str("type").unwrap_or("ANY").to_owned(),
                    default: param.str("default").map(str::to_owned),
                }),
                kind => Err(format!("a parameter that is {} is not served", kind.unwrap_or("of no kind"))),
            }
        })
        .collect()
}

pub struct Call {
    remote: Arc<Remote>,
    catalog: String,
    schema: String,
    name: String,
    params: Vec<String>,
}

impl Call {
    pub fn new(remote: &Arc<Remote>, catalog: &str, schema: &str, name: &str, params: &[Param]) -> Self {
        Self {
            remote: Arc::clone(remote),
            catalog: catalog.to_owned(),
            schema: schema.to_owned(),
            name: name.to_owned(),
            params: params.iter().map(|p| p.name.clone()).collect(),
        }
    }

    async fn run(&self, given: Vec<(String, Value)>) -> Result<(SchemaRef, Rows), DataFusionError> {
        // By place as far as there are any, since some have no name to be given by.
        let find = |name: &String| given.iter().find(|(n, _)| n == name).map(|(_, value)| value.clone());
        let args: Vec<Value> = self.params.iter().map_while(find).collect();
        let named = self.params.iter().skip(args.len()).filter_map(|p| Some((p.as_str().into(), find(p)?))).collect();
        let (lent, opened) = self.remote.lend(&self.catalog).await?;
        let fields = vec![
            ("function", self.name.as_str().into()),
            ("schema", self.schema.as_str().into()),
            ("args", Value::Array(args)),
            ("named", Value::Map(named)),
        ];
        let reply = lent.ask(opened.ns, OP_RPC_SCALAR, fields)?;
        let mut rows = Rows { reply, decoder: StreamDecoder::new(), ahead: Vec::new() };
        loop {
            if let Some(schema) = rows.decoder.schema() {
                return Ok((schema, rows));
            }
            if !rows.read().await? {
                return Err(RemoteError::unexpected("rows of no schema").into());
            }
        }
    }
}

/// What the remote answers, as it comes.
struct Rows {
    reply: Reply<Lent>,
    decoder: StreamDecoder,
    /// Decoded, and not yet given.
    ahead: Vec<RecordBatch>,
}

impl Rows {
    /// Takes one frame; `false` if there was no more.
    async fn read(&mut self) -> Result<bool, DataFusionError> {
        let Some(frame) = self.reply.next().await? else {
            return Ok(false);
        };
        let mut arrow = Buffer::from_vec(frame.body);
        while let Some(batch) = self.decoder.decode(&mut arrow)? {
            self.ahead.push(batch);
        }
        Ok(true)
    }

    async fn next(&mut self) -> Result<Option<Vec<RecordBatch>>, DataFusionError> {
        while self.ahead.is_empty() {
            if !self.read().await? {
                return Ok(None);
            }
        }
        Ok(Some(std::mem::take(&mut self.ahead)))
    }
}

fn said(error: DataFusionError) -> String {
    match error.find_root() {
        DataFusionError::External(said) => said.to_string(),
        other => other.to_string(),
    }
}

#[async_trait]
impl RpcFunction for Call {
    async fn call(&self, args: Vec<(String, Value)>) -> Result<(SchemaRef, Answer), String> {
        let (schema, rows) = self.run(args).await.map_err(said)?;
        let answer = stream::try_unfold(rows, |mut rows| async {
            Ok(rows.next().await.map_err(said)?.map(|batches| (batches, rows)))
        });
        Ok((schema, answer.boxed()))
    }
}
