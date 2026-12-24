use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use arrow::ipc::writer::StreamWriter;
use futures::{FutureExt, StreamExt};
use rmpv::Value;
use tokio::sync::Semaphore;

use crate::error::log_panic;
use crate::event::{Outcome, PendingEvent};
use crate::frame::*;
use crate::stream::{Outbound, frame_rows};
use n6k_fusion_common::memory::{Exhausted, RowReservation};
use n6k_fusion_protocol::provider::{Error, Provider, RpcSignature};

pub struct RpcError {
    pub exception_type: &'static str,
    pub message: String,
}

impl RpcError {
    fn invalid_input(message: impl Into<String>) -> Self {
        Self { exception_type: "InvalidInputException", message: message.into() }
    }
}

/// The client's arguments by parameter name: `args` positionally, then `named`.
pub fn bind_arguments(
    function: &str,
    rpc: &RpcSignature,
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
    if let Some(missing) =
        rpc.params.iter().find(|p| p.default.is_none() && !bound.iter().any(|(name, _)| *name == p.name))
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

fn out_of_memory(e: Exhausted) -> RpcError {
    RpcError::invalid_input(crate::error::LinkError::from(e).message)
}

pub struct Call {
    pub ns: i64,
    pub id: i64,
    pub function_name: String,
    pub schema: String,
    pub provider: Arc<dyn Provider>,
    pub args: Vec<(String, Value)>,
    pub credits: Arc<Semaphore>,
    pub outbound: Outbound,
}

impl Call {
    pub async fn run(self, mut entry: PendingEvent) {
        let (ns, id, outbound) = (self.ns, self.id, self.outbound.clone());
        let done = AssertUnwindSafe(self.respond(&mut entry)).catch_unwind().await;
        let done = done.unwrap_or_else(|panic| {
            log_panic("an RPC", &*panic);
            Err(RpcError::invalid_input("n6k-fusion failed on this call"))
        });
        match &done {
            Ok(()) => entry.end(Outcome::Ok, None),
            Err(error) => entry.end(Outcome::Error, Some(error.message.clone())),
        }
        if let Err(error) = done {
            let _ = outbound.send(err_frame(id, ns, error.exception_type, &error.message));
        }
    }

    /// Notes the rows as it sends them.
    async fn respond(self, entry: &mut PendingEvent) -> Result<(), RpcError> {
        let raised = |e: Error| RpcError::invalid_input(format!("{}: {e}", self.function_name));
        // Not a client transaction's: it is one of its own.
        let mut transaction = self.provider.begin(true).await.map_err(raised)?;
        let mut answer = transaction.call(&self.schema, &self.function_name, self.args).await.map_err(raised)?;
        let mut sent = 0;
        let encode_error = |e: arrow::error::ArrowError| RpcError::invalid_input(e.to_string());
        let mut writer = StreamWriter::try_new(Vec::new(), &answer.schema).map_err(encode_error)?;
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
        while let Some(batch) = answer.batches.next().await {
            let batch = batch.map_err(raised)?;
            let _kept = RowReservation::of([&batch]).map_err(out_of_memory)?;
            let most = frame_rows(&batch);
            for offset in (0..batch.num_rows()).step_by(most) {
                self.credits.acquire().await.map_err(|_| RpcError::invalid_input("request ended"))?.forget();
                let rows = batch.slice(offset, most.min(batch.num_rows() - offset));
                writer.write(&rows).map_err(encode_error)?;
                let frame = chunk(&std::mem::take(writer.get_mut()));
                self.outbound.send_rows(vec![frame]).await.map_err(|e| RpcError::invalid_input(e.message))?;
                sent += rows.num_rows() as u64;
                entry.note(|event| event.rows = Some(sent));
            }
        }
        writer.finish().map_err(encode_error)?;
        send(chunk(&std::mem::take(writer.get_mut())))?;
        let mut end = vec![("t", Value::from(FT_RESP_END))];
        end.extend(header(vec![("rowcount", Value::Nil)]));
        entry.note(|event| event.rows = Some(sent));
        send(encode(end, &[]))?;
        transaction.rollback().await;
        Ok(())
    }
}
