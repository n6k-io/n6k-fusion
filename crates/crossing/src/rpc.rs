use std::panic::AssertUnwindSafe;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use arrow::datatypes::Schema;
use arrow::error::ArrowError;
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::RecordBatch;
use futures::{FutureExt, Stream, StreamExt};
use rmpv::Value;
use tokio::sync::Semaphore;
use tokio::time::timeout;

use crate::connection::NO_SESSION;
use crate::frame::*;
use crate::stream::{Outbound, frame_rows};
use n6k_fusion_common::context;
use n6k_fusion_common::memory::RowReservation;
use n6k_fusion_protocol::provider::{Error, ErrorKind, Provider, RpcSignature};
use n6k_fusion_serving::error::{LinkError, log_panic};
use n6k_fusion_serving::event::{Outcome, PendingEvent};
use n6k_fusion_serving::places::{Wants, query_time};

pub struct RpcError {
    pub exception_type: &'static str,
    pub message: String,
    pub is_idle: bool,
}

impl RpcError {
    fn invalid_input(message: impl Into<String>) -> Self {
        Self { exception_type: "InvalidInputException", message: message.into(), is_idle: false }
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

/// A frame that answers the request `id`.
pub fn response(frame_type: i64, id: i64, ns: i64, rest: Vec<(&'static str, Value)>, body: &[u8]) -> Vec<u8> {
    let mut fields = vec![("t", frame_type.into()), ("id", id.into())];
    fields.extend((ns != NO_SESSION).then(|| ("ns", ns.into())));
    fields.extend(rest);
    encode(fields, body)
}

pub fn err_frame(id: i64, ns: i64, exception_type: &str, message: &str) -> Vec<u8> {
    let said = vec![("exception_type", exception_type.into()), ("exception_message", message.into())];
    response(FT_ERR, id, ns, said, &[])
}

/// What a request that gives rows is answered with.
#[derive(Clone)]
pub struct Answering {
    pub ns: i64,
    pub id: i64,
    pub credits: Arc<Semaphore>,
    pub outbound: Outbound,
    /// How long it may wait for its client to take rows.
    pub idle_timeout: Option<Duration>,
    /// Set before the client can read the last frame: it may use the id again at once.
    pub ended: Arc<AtomicBool>,
}

fn unsent(e: ArrowError) -> LinkError {
    LinkError::invalid_input(e.to_string())
}

impl Answering {
    fn frame(&self, frame_type: i64, rest: Vec<(&'static str, Value)>, body: &[u8]) -> Vec<u8> {
        response(frame_type, self.id, self.ns, rest, body)
    }

    fn send(&self, frame: Vec<u8>) -> Result<(), LinkError> {
        self.outbound.send(frame).map_err(|_| LinkError::invalid_input("socket closed"))
    }

    async fn wait_for_client<T>(&self, client: impl Future<Output = T>) -> Result<T, LinkError> {
        let clock = context::clock();
        let client = clock.pause_for(client);
        match self.idle_timeout {
            Some(most) => timeout(most, client).await.map_err(|_| LinkError::unread(most)),
            None => Ok(client.await),
        }
    }

    /// All but `RESP_END`. A chunk takes a credit, but the last, which has no rows. `sent` is told how many rows each
    /// has.
    pub async fn rows(
        &self,
        schema: &Schema,
        batches: impl Stream<Item = Result<RecordBatch, LinkError>>,
        mut sent: impl FnMut(u64),
    ) -> Result<(), LinkError> {
        let mut batches = pin!(batches);
        let mut writer = StreamWriter::try_new(Vec::new(), schema).map_err(unsent)?;
        self.send(self.frame(FT_RESP_SCHEMA, Vec::new(), &std::mem::take(writer.get_mut())))?;
        let chunk = |body: &[u8]| self.frame(FT_RESP_CHUNK, vec![("arrow", true.into())], body);
        while let Some(batch) = batches.next().await {
            let batch = batch?;
            let _kept = RowReservation::of([&batch])?;
            let most = frame_rows(&batch);
            for offset in (0..batch.num_rows()).step_by(most) {
                let credit = self.wait_for_client(self.credits.acquire()).await?;
                credit.map_err(|_| LinkError::invalid_input("request ended"))?.forget();
                let rows = batch.slice(offset, most.min(batch.num_rows() - offset));
                writer.write(&rows).map_err(unsent)?;
                let frames = vec![chunk(&std::mem::take(writer.get_mut()))];
                self.wait_for_client(self.outbound.send_rows(frames)).await??;
                sent(rows.num_rows() as u64);
            }
        }
        writer.finish().map_err(unsent)?;
        self.send(chunk(&std::mem::take(writer.get_mut())))
    }

    pub fn end(&self, rest: Vec<(&'static str, Value)>) -> Result<(), LinkError> {
        self.ended.store(true, Ordering::SeqCst);
        self.send(self.frame(FT_RESP_END, rest, &[]))
    }

    pub fn fail(&self, error: &RpcError) {
        self.ended.store(true, Ordering::SeqCst);
        let _ = self.outbound.send(err_frame(self.id, self.ns, error.exception_type, &error.message));
    }
}

pub struct Call {
    pub function_name: String,
    pub schema: String,
    pub provider: Arc<dyn Provider>,
    pub args: Vec<(String, Value)>,
    pub wants: Wants,
    pub answering: Answering,
}

impl Call {
    pub async fn run(self, mut entry: PendingEvent) {
        let answering = self.answering.clone();
        let clock = context::clock();
        let done = async { clock.run(self.respond(&mut entry)).await.map_err(LinkError::from)? };
        let done = AssertUnwindSafe(done).catch_unwind().await;
        let done = done.unwrap_or_else(|panic| {
            log_panic("an RPC", &*panic);
            Err(RpcError::invalid_input("n6k-fusion failed on this call"))
        });
        match &done {
            Ok(()) => entry.end(Outcome::Ok, None),
            Err(error) => {
                let outcome = if error.is_idle { Outcome::Idle } else { Outcome::Error };
                entry.end(outcome, Some(error.message.clone()));
            }
        }
        if let Err(error) = done {
            answering.fail(&error);
        }
    }

    /// Notes the rows as it sends them.
    async fn respond(self, entry: &mut PendingEvent) -> Result<(), RpcError> {
        let named = |Error { kind, message }: Error| Error::new(kind, format!("{}: {message}", self.function_name));
        // Every error of a call is of one kind, but that of a limit.
        let failed = |e: LinkError| match e.is_limit {
            true => e.into(),
            false => RpcError { is_idle: e.is_idle, ..RpcError::invalid_input(e.message) },
        };
        let raised = |e: Error| match e.kind {
            ErrorKind::Limited => LinkError::from(named(e)),
            _ => LinkError::invalid_input(named(e).message),
        };
        let (clock, limits) = (context::clock(), self.provider.limits());
        query_time(&limits).inspect(|most| clock.limit_to(*most));
        let places = clock.pause_for(self.wants.on(&limits).places()).await.map_err(raised).map_err(failed)?;
        // Not a client transaction's: it is one of its own.
        let mut transaction = self.provider.begin(true).await.map_err(raised).map_err(failed)?;
        let answer = transaction.call(&self.schema, &self.function_name, self.args).await;
        let answer = answer.map_err(raised).map_err(failed)?;
        let batches = answer.batches.map(|batch| batch.map_err(raised));
        let mut sent = 0;
        let note = |rows| {
            sent += rows;
            entry.note(|event| event.rows = Some(sent));
        };
        self.answering.rows(&answer.schema, batches, note).await.map_err(failed)?;
        entry.note(|event| event.rows = Some(sent));
        // The client may ask for the next as soon as it has the end.
        drop(places);
        self.answering.end(vec![("rowcount", Value::Nil)]).map_err(failed)?;
        transaction.rollback().await;
        Ok(())
    }
}
