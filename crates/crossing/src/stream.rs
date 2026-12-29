//! What a link sends its client.

use std::collections::HashMap;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use n6k_fusion_common::memory::{ClientMemory, Reservation};
use rmpv::Value;
use tokio::sync::Notify;
use tokio::sync::mpsc::UnboundedSender;

use crate::frame::*;
pub use n6k_fusion_protocol::stream::*;
use n6k_fusion_serving::error::LinkError;

/// What waits to be sent to the client.
#[derive(Default)]
struct Queue {
    bytes: AtomicUsize,
    sent: Notify,
}

/// A frame on its way to the client, counted in its memory until it is sent.
pub struct QueuedFrame {
    pub bytes: Vec<u8>,
    _held: Reservation,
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
    memory: Arc<ClientMemory>,
    queue: Arc<Queue>,
}

impl Outbound {
    pub fn new(sender: UnboundedSender<QueuedFrame>, memory: Arc<ClientMemory>) -> Self {
        Self { sender, memory, queue: Arc::default() }
    }

    fn reservation(&self) -> Reservation {
        Reservation::new(Arc::clone(&self.memory))
    }

    fn queue(&self, bytes: Vec<u8>, held: Reservation) -> Result<(), Closed> {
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

    fn send_held(&self, frames: Vec<Vec<u8>>, held: &Reservation) -> Result<(), LinkError> {
        for frame in frames {
            let held = held.split(frame.len());
            self.queue(frame, held).map_err(|_| LinkError::invalid_input("socket closed"))?;
        }
        Ok(())
    }

    async fn reserve_room(&self, frames: &[Vec<u8>]) -> Result<Reservation, LinkError> {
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
    pub async fn reserve_room(&self, frames: &[Vec<u8>]) -> Result<Reservation, LinkError> {
        self.outbound.reserve_room(frames).await
    }

    /// `held` is from their `reserve_room`.
    pub fn send_rows(&self, frames: Vec<Vec<u8>>, held: &Reservation) -> Result<(), LinkError> {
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

pub fn link_end(ns: i64, link: i64, error: Option<&LinkError>) -> Vec<u8> {
    let mut header = vec![("t", FT_LINK_END.into()), ("ns", ns.into()), ("link", link.into())];
    if let Some(error) = error {
        header.push(("exception_type", Value::from(error.exception_type)));
        header.push(("exception_message", Value::from(error.message.as_str())));
    }
    encode(header, &[])
}

/// `ERROR\n<type>\n<message>` on control (crossing's `ControlError`).
pub fn control_error(error: &LinkError) -> String {
    format!("ERROR\n{}\n{}", error.exception_type, error.message)
}

/// How many frames the client has sent on each stream that it has not been given credit for again.
pub type Uncredited = Arc<Mutex<HashMap<i64, i64>>>;

/// What the client sends on a statement's near → far streams.
pub enum Incoming {
    Data { stream: i64, payload: Vec<u8>, held: Reservation },
    End { stream: i64 },
}
