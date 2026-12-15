use std::sync::Arc;

use datafusion::arrow::ipc::writer::StreamWriter;
use rmpv::Value;
use tokio::sync::Semaphore;

use n6k_fusion_core::database::{Rpc, RpcFunction};
use crate::frame::*;
use crate::stream::{MAX_FRAME_ROWS, Outbound};

pub struct RpcError {
    pub exception_type: &'static str,
    pub message: String,
}

impl RpcError {
    fn invalid_input(message: impl Into<String>) -> Self {
        Self {
            exception_type: "InvalidInputException",
            message: message.into(),
        }
    }
}

/// The client's arguments by parameter name: `args` positionally, then `named`.
pub fn bind_arguments(
    function: &str,
    rpc: &Rpc,
    args: &[Value],
    named: &[(Value, Value)],
) -> Result<Vec<(String, Value)>, RpcError> {
    if args.len() > rpc.params.len() {
        return Err(RpcError::invalid_input(format!(
            "{function} takes at most {} arguments, got {}",
            rpc.params.len(),
            args.len()
        )));
    }
    let mut bound: Vec<(String, Value)> =
        rpc.params.iter().zip(args).map(|(p, v)| (p.name.clone(), v.clone())).collect();
    for (key, value) in named {
        let Some(key) = key.as_str() else {
            return Err(RpcError::invalid_input(format!("{function}: a named argument has no name")));
        };
        if !rpc.params.iter().any(|p| p.name == key) {
            return Err(RpcError::invalid_input(format!("{function} has no parameter {key}")));
        }
        if bound.iter().any(|(name, _)| name == key) {
            return Err(RpcError::invalid_input(format!("{function}: {key} is given twice")));
        }
        bound.push((key.to_owned(), value.clone()));
    }
    if let Some(missing) = rpc
        .params
        .iter()
        .find(|p| p.default.is_none() && !bound.iter().any(|(name, _)| *name == p.name))
    {
        return Err(RpcError::invalid_input(format!("{function} needs {}", missing.name)));
    }
    Ok(bound)
}

pub fn err_frame(id: i64, ns: i64, exception_type: &str, message: &str) -> Vec<u8> {
    encode(
        vec![
            ("t", FT_ERR.into()),
            ("id", id.into()),
            ("ns", ns.into()),
            ("exception_type", exception_type.into()),
            ("exception_message", message.into()),
        ],
        &[],
    )
}

pub struct Call {
    pub ns: i64,
    pub id: i64,
    pub function_name: String,
    pub function: Arc<dyn RpcFunction>,
    pub returns: datafusion::arrow::datatypes::SchemaRef,
    pub args: Vec<(String, Value)>,
    pub credits: Arc<Semaphore>,
    pub outbound: Outbound,
}

impl Call {
    pub async fn run(self) {
        let (ns, id, outbound) = (self.ns, self.id, self.outbound.clone());
        if let Err(error) = self.respond().await {
            let _ = outbound.send(err_frame(id, ns, error.exception_type, &error.message));
        }
    }

    async fn respond(self) -> Result<(), RpcError> {
        let function = Arc::clone(&self.function);
        let args = self.args;
        let batches = n6k_fusion_core::context::blocking(move || function.call(args))
            .await
            .map_err(|e| RpcError::invalid_input(e.to_string()))?
            .map_err(|e| RpcError::invalid_input(format!("{}: {e}", self.function_name)))?;
        let encode_error = |e: datafusion::arrow::error::ArrowError| RpcError::invalid_input(e.to_string());
        let mut writer = StreamWriter::try_new(Vec::new(), &self.returns).map_err(encode_error)?;
        let header = |extra: Vec<(&'static str, Value)>| {
            let mut fields = vec![("id", Value::from(self.id)), ("ns", Value::from(self.ns))];
            fields.extend(extra);
            fields
        };
        let send = |frame: Vec<u8>| self.outbound.send(frame).map_err(|_| RpcError::invalid_input("socket closed"));
        let mut resp_schema = vec![("t", Value::from(FT_RESP_SCHEMA))];
        resp_schema.extend(header(Vec::new()));
        send(encode(resp_schema, &std::mem::take(writer.get_mut())))?;
        let chunk = |body: &[u8]| {
            let mut fields = vec![("t", Value::from(FT_RESP_CHUNK))];
            fields.extend(header(vec![("arrow", Value::from(true))]));
            encode(fields, body)
        };
        for batch in batches {
            for offset in (0..batch.num_rows()).step_by(MAX_FRAME_ROWS) {
                let rows = batch.slice(offset, MAX_FRAME_ROWS.min(batch.num_rows() - offset));
                writer.write(&rows).map_err(encode_error)?;
                self.credits
                    .acquire()
                    .await
                    .map_err(|_| RpcError::invalid_input("request ended"))?
                    .forget();
                send(chunk(&std::mem::take(writer.get_mut())))?;
            }
        }
        writer.finish().map_err(encode_error)?;
        send(chunk(&std::mem::take(writer.get_mut())))?;
        let mut end = vec![("t", Value::from(FT_RESP_END))];
        end.extend(header(vec![("rowcount", Value::Nil)]));
        send(encode(end, &[]))
    }
}
