//! A remote's RPCs.

use std::io::Cursor;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::DataFusionError;
use n6k_fusion_core::database::{Param, RpcFunction};
use n6k_fusion_core::memory;
use n6k_fusion_crossing::frame::{Header, OP_RPC_SCALAR};
use rmpv::Value;
use tokio::runtime::Handle;

use crate::client::Remote;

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

    async fn run(&self, given: Vec<(String, Value)>) -> Result<(SchemaRef, Vec<RecordBatch>), DataFusionError> {
        // By place as far as there are any, since some have no name to be given by.
        let find = |name: &String| given.iter().find(|(n, _)| n == name).map(|(_, value)| value.clone());
        let args: Vec<Value> = self.params.iter().map_while(find).collect();
        let named = self.params.iter().skip(args.len()).filter_map(|p| Some((p.as_str().into(), find(p)?))).collect();
        let (lent, opened) = self.remote.lend(&self.catalog).await?;
        let held = memory::reservation("rows of a remote RPC");
        let fields = vec![
            ("function", self.name.as_str().into()),
            ("schema", self.schema.as_str().into()),
            ("args", Value::Array(args)),
            ("named", Value::Map(named)),
        ];
        let (_, arrow) = lent.request(opened.ns, OP_RPC_SCALAR, fields, |bytes| held.try_grow(bytes)).await?;
        let reader = StreamReader::try_new(Cursor::new(arrow), None)?;
        Ok((reader.schema(), reader.collect::<Result<_, _>>()?))
    }
}

impl RpcFunction for Call {
    fn call(&self, args: Vec<(String, Value)>) -> Result<(SchemaRef, Vec<RecordBatch>), String> {
        Handle::current().block_on(self.run(args)).map_err(|e| match e.find_root() {
            DataFusionError::External(said) => said.to_string(),
            other => other.to_string(),
        })
    }
}
