//! A link's streams: their numbering, and the frames that carry them.

use std::collections::HashMap;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use datafusion::arrow::array::Array;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use rmpv::Value;
use tokio::sync::Notify;
use tokio::sync::mpsc::UnboundedSender;

use crate::error::LinkError;
use crate::frame::*;

pub const CONTROL_STREAM: i64 = 0;
const STREAM_DATA_MAX_BODY: usize = 512 * 1024;
/// DuckDB's STANDARD_VECTOR_SIZE: the client refuses a row frame larger than this
/// (`n6k_link.cpp`, "rows in one frame"). Not in the protocol doc.
pub const MAX_FRAME_ROWS: usize = 2048;
const ROWS_FRAME_BYTES: usize = 1 << 20;
/// Of one direction of a slice, and the slices of a plan.
const MAX_STREAMS: usize = 1024;
const PLAN_PREFIX: &str = "PLAN\n";
pub const CROSSING_COMMIT: &str = "COMMIT";
pub const CROSSING_ROLLBACK: &str = "ROLLBACK";
pub const CROSSING_DONE: &str = "DONE";

/// What waits to be sent to the client.
#[derive(Default)]
struct Queue {
    bytes: AtomicUsize,
    sent: Notify,
}

/// A frame on its way to the client, counted in its memory until it is sent.
pub struct QueuedFrame {
    pub bytes: Vec<u8>,
    _held: MemoryReservation,
    _queued: Queued,
}

struct Queued {
    queue: Arc<Queue>,
    bytes: usize,
}

impl Drop for Queued {
    fn drop(&mut self) {
        self.queue.bytes.fetch_sub(self.bytes, Ordering::SeqCst);
        self.queue.sent.notify_waiters();
    }
}

#[derive(Debug)]
pub struct Closed;

#[derive(Clone)]
pub struct Outbound {
    sender: UnboundedSender<QueuedFrame>,
    memory: Arc<dyn MemoryPool>,
    queue: Arc<Queue>,
}

impl Outbound {
    pub fn new(sender: UnboundedSender<QueuedFrame>, memory: Arc<dyn MemoryPool>) -> Self {
        Self { sender, memory, queue: Arc::default() }
    }

    fn reservation(&self) -> MemoryReservation {
        MemoryConsumer::new("frames").register(&self.memory)
    }

    fn queue(&self, bytes: Vec<u8>, held: MemoryReservation) -> Result<(), Closed> {
        self.queue.bytes.fetch_add(bytes.len(), Ordering::SeqCst);
        let queued = Queued { queue: Arc::clone(&self.queue), bytes: bytes.len() };
        self.sender.send(QueuedFrame { bytes, _held: held, _queued: queued }).map_err(|_| Closed)
    }

    /// For frames without rows, which may go past the limit: an error must reach the client.
    pub fn send(&self, bytes: Vec<u8>) -> Result<(), Closed> {
        let held = self.reservation();
        held.grow(bytes.len());
        self.queue(bytes, held)
    }

    /// Waits while there is no memory for `frames` and the client has others to take.
    pub async fn send_rows(&self, frames: Vec<Vec<u8>>) -> Result<(), LinkError> {
        let held = self.reserve_room(&frames).await?;
        self.send_held(frames, &held)
    }

    fn send_held(&self, frames: Vec<Vec<u8>>, held: &MemoryReservation) -> Result<(), LinkError> {
        for frame in frames {
            let held = held.split(frame.len());
            self.queue(frame, held).map_err(|_| LinkError::invalid_input("socket closed"))?;
        }
        Ok(())
    }

    async fn reserve_room(&self, frames: &[Vec<u8>]) -> Result<MemoryReservation, LinkError> {
        let held = self.reservation();
        let bytes = frames.iter().map(Vec::len).sum();
        loop {
            let mut sent = pin!(self.queue.sent.notified());
            sent.as_mut().enable();
            let waiting = self.queue.bytes.load(Ordering::SeqCst) > 0;
            match held.try_grow(bytes) {
                Ok(()) => return Ok(held),
                Err(_) if waiting => sent.await,
                Err(error) => return Err(error.into()),
            }
        }
    }
}

/// Where a link is. Its tasks move it on, as they say so to the client.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Stage {
    /// Waiting for the next control frame.
    #[default]
    Open,
    /// A statement runs.
    Running,
    /// Its transaction ends, or has: there is nothing left to roll back.
    Ending,
    /// `LINK_END` has been sent, and nothing follows it, though what it ran may take a moment to stop.
    Ended,
}

/// A link's frames, and its stage.
#[derive(Clone)]
pub struct LinkOut {
    outbound: Outbound,
    stage: Arc<Mutex<Stage>>,
}

impl LinkOut {
    pub fn new(outbound: Outbound) -> Self {
        Self { outbound, stage: Arc::default() }
    }

    fn locked(&self) -> MutexGuard<'_, Stage> {
        self.stage.lock().expect("stage lock poisoned")
    }

    pub fn stage(&self) -> Stage {
        *self.locked()
    }

    /// Nothing, once it has ended.
    pub fn enter(&self, stage: Stage) {
        let mut now = self.locked();
        if *now != Stage::Ended {
            *now = stage;
        }
    }

    fn unless_ended(&self, send: impl FnOnce(&Outbound) -> Result<(), LinkError>) -> Result<(), LinkError> {
        let stage = self.locked();
        if *stage == Stage::Ended {
            return Err(LinkError::invalid_input("link ended"));
        }
        send(&self.outbound)
    }

    pub fn send(&self, frame: Vec<u8>) -> Result<(), LinkError> {
        self.unless_ended(|out| out.send(frame).map_err(|_| LinkError::invalid_input("socket closed")))
    }

    /// Waits while there is no memory for `frames` and the client has others to take.
    pub async fn reserve_room(&self, frames: &[Vec<u8>]) -> Result<MemoryReservation, LinkError> {
        self.outbound.reserve_room(frames).await
    }

    /// `held` is from their `reserve_room`.
    pub fn send_rows(&self, frames: Vec<Vec<u8>>, held: &MemoryReservation) -> Result<(), LinkError> {
        self.unless_ended(|out| out.send_held(frames, held))
    }

    /// Says that a statement is done, in `frames`: the client may send the next from then on.
    pub fn done(&self, frames: Vec<Vec<u8>>) -> Result<(), LinkError> {
        self.enter(Stage::Open);
        frames.into_iter().try_for_each(|frame| self.send(frame))
    }

    /// From now on it can no longer be cancelled. An error if it has ended.
    pub fn enter_ending(&self) -> Result<(), LinkError> {
        let mut stage = self.locked();
        if *stage == Stage::Ended {
            return Err(LinkError::invalid_input("link ended"));
        }
        *stage = Stage::Ending;
        Ok(())
    }

    /// `frame` is a `LINK_END`, sent once `before` has run. `false`, and neither, if it is ending or has ended.
    pub fn end_unless_ending(&self, frame: Vec<u8>, before: impl FnOnce()) -> bool {
        let mut stage = self.locked();
        if matches!(*stage, Stage::Ending | Stage::Ended) {
            return false;
        }
        before();
        *stage = Stage::Ended;
        let _ = self.outbound.send(frame);
        true
    }

    /// Nothing more is sent. Gives the stage it was in.
    pub fn silence(&self) -> Stage {
        std::mem::replace(&mut *self.locked(), Stage::Ended)
    }

    /// `LINK_END`, unless it has been sent.
    pub fn end(&self, frame: Vec<u8>) {
        let mut stage = self.locked();
        if std::mem::replace(&mut *stage, Stage::Ended) != Stage::Ended {
            let _ = self.outbound.send(frame);
        }
    }
}

/// How many of a batch's rows go in a frame: of wide ones, about 1 MB.
pub fn frame_rows(batch: &RecordBatch) -> usize {
    let sizes = batch.columns().iter().map(|c| c.to_data().get_slice_memory_size().unwrap_or(0));
    let row = sizes.sum::<usize>() / batch.num_rows().max(1);
    (ROWS_FRAME_BYTES / row.max(1)).clamp(1, MAX_FRAME_ROWS)
}

pub struct PlanFrame {
    pub ends_transaction: bool,
    pub streams: i64,
    pub slices: Vec<i64>,
    pub plan: String,
}

impl PlanFrame {
    /// What `parse_plan_frame` reads.
    pub fn text(&self) -> String {
        let slices: Vec<String> = self.slices.iter().map(i64::to_string).collect();
        let Self { ends_transaction, streams, plan, .. } = self;
        format!("{PLAN_PREFIX}{}\n{streams}\n{}\n{plan}", i32::from(*ends_transaction), slices.join(","))
    }
}

/// `PLAN\n<ends_transaction>\n<streams>\n<slice,...>\n<substrait json>` (crossing's `CrossingPlanFrame`).
pub fn parse_plan_frame(header: &str) -> Result<Option<PlanFrame>, LinkError> {
    let Some(body) = header.strip_prefix(PLAN_PREFIX) else {
        return Ok(None);
    };
    let mut parts = body.splitn(4, '\n');
    let bad = || LinkError::invalid_input("malformed PLAN frame");
    let ends_transaction = match parts.next() {
        Some("0") => false,
        Some("1") => true,
        _ => return Err(bad()),
    };
    let streams = parts.next().ok_or_else(bad)?.parse().map_err(|_| bad())?;
    let slices: Vec<i64> =
        parts.next().ok_or_else(bad)?.split(',').map(|s| s.parse().map_err(|_| bad())).collect::<Result<_, _>>()?;
    if !(1..=MAX_STREAMS as i64).contains(&streams) {
        return Err(LinkError::invalid_input(format!("a plan has 1 to {MAX_STREAMS} streams, not {streams}")));
    }
    if slices.len() > MAX_STREAMS {
        return Err(LinkError::invalid_input(format!("a plan has at most {MAX_STREAMS} slices")));
    }
    let plan = parts.next().ok_or_else(bad)?.to_owned();
    Ok(Some(PlanFrame { ends_transaction, streams, slices, plan }))
}

/// Crossing's stream numbering: slice, direction, then the slice's own stream.
pub fn slice_stream(slice: i64, into_far: bool, stream: i64) -> i64 {
    1 + ((((slice << 1) | i64::from(into_far)) << 16) | stream)
}

pub fn stream_data_frames(ns: i64, link: i64, stream: i64, payload: &[u8]) -> Vec<Vec<u8>> {
    let chunks: Vec<&[u8]> =
        if payload.is_empty() { vec![payload] } else { payload.chunks(STREAM_DATA_MAX_BODY).collect() };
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
    encode(vec![("t", FT_STREAM_END.into()), ("ns", ns.into()), ("link", link.into()), ("stream", stream.into())], &[])
}

pub fn link_end(ns: i64, link: i64, error: Option<&LinkError>) -> Vec<u8> {
    let mut header = vec![("t", FT_LINK_END.into()), ("ns", ns.into()), ("link", link.into())];
    if let Some(error) = error {
        header.push(("exception_type", Value::from(error.exception_type)));
        header.push(("exception_message", Value::from(error.message.as_str())));
    }
    encode(header, &[])
}

/// How many frames the client has sent on each stream that it has not been given credit for again.
pub type Uncredited = Arc<Mutex<HashMap<i64, i64>>>;

/// What the client sends on a statement's near → far streams.
pub enum Incoming {
    Data { stream: i64, payload: Vec<u8>, held: MemoryReservation },
    End { stream: i64 },
}

/// Whether a stream carries rows near → far (a seam), rather than far → near.
pub fn carries_rows_to_far(stream: i64) -> bool {
    stream > CONTROL_STREAM && ((stream - 1) >> 16) & 1 == 1
}

/// `ERROR\n<type>\n<message>` on control (crossing's `ControlError`).
pub fn control_error(error: &LinkError) -> String {
    format!("ERROR\n{}\n{}", error.exception_type, error.message)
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
        assert_eq!(frame.text(), "PLAN\n1\n11\n0\n{\"a\":1}");
        assert_eq!((frame.streams, frame.slices, frame.plan.as_str()), (11, vec![0], "{\"a\":1}"));
        assert!(parse_plan_frame("COMMIT").unwrap().is_none());
    }

    #[test]
    fn stream_numbering_matches_crossing() {
        assert_eq!(slice_stream(0, false, 0), 1);
        assert_eq!(slice_stream(0, false, 10), 11);
        assert_eq!(slice_stream(0, true, 0), 65537);
    }
}
