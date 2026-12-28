//! A link: one transaction on the remote, and the statements it runs, one at a time.

use std::collections::{HashMap, HashSet, VecDeque};

use arrow::buffer::Buffer;
use arrow::ipc::reader::StreamDecoder;
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::RecordBatch;
use n6k_fusion_common::wire;
use n6k_fusion_common::wire::plan::{From, Slice, Work};
use n6k_fusion_protocol::frame::*;
use n6k_fusion_protocol::provider::{Declared, Error, ErrorKind};
use n6k_fusion_protocol::stream::{
    CONTROL_STREAM, CROSSING_COMMIT, CROSSING_DONE, PlanFrame, frame_rows, slice_stream, split_payload, stream_credit,
    stream_data_frames, stream_end, stream_payload,
};
use rmpv::Value;
use tokio::sync::mpsc::UnboundedReceiver;

use crate::client::{AnswerTo, Frame, Lent, RemoteError};

/// What the remote says of a statement.
enum Said {
    /// Of one frame, which is to be credited.
    Rows(i64, Vec<RecordBatch>),
    Ended(i64),
    Done,
    /// The transaction has ended.
    Over,
}

pub struct Link {
    lent: Lent,
    catalog: String,
    ns: i64,
    id: i64,
    frames: UnboundedReceiver<Frame>,
    partial: HashMap<i64, Vec<u8>>,
    arrow: HashMap<i64, StreamDecoder>,
    /// The frames that may yet be sent on each stream.
    credits: HashMap<i64, i64>,
    stashed: VecDeque<Said>,
    /// Results that have ended, of the statement that runs.
    ended: HashSet<i64>,
    /// The first slice of the statement that runs, and of the next. A stream carries rows of one statement only, so no two
    /// on a link have a slice of the same number.
    first: i64,
    next: i64,
    running: bool,
    /// Nothing has been said of the statement that runs.
    unanswered: bool,
    /// The statement that runs is all of its transaction: the link's end is its own.
    alone: bool,
    over: bool,
    /// Why a statement failed, which no one may have waited to hear.
    failure: Option<Error>,
}

impl Link {
    pub fn open(lent: Lent, catalog: &str, ns: i64) -> Result<Self, RemoteError> {
        let id = lent.next_number();
        let frames = lent.subscribe_answers(AnswerTo::Link(ns, id))?;
        let link = Self {
            lent,
            catalog: catalog.to_owned(),
            ns,
            id,
            frames,
            partial: HashMap::new(),
            arrow: HashMap::new(),
            credits: HashMap::new(),
            stashed: VecDeque::new(),
            ended: HashSet::new(),
            first: 0,
            next: 0,
            running: false,
            unanswered: false,
            alone: false,
            over: false,
            failure: None,
        };
        link.tell(FT_LINK_OPEN)?;
        Ok(link)
    }

    fn tell(&self, frame_type: i64) -> Result<(), RemoteError> {
        let header: Vec<(&str, Value)> =
            vec![("t", frame_type.into()), ("ns", self.ns.into()), ("link", self.id.into())];
        self.lent.send(encode(header, &[]))
    }

    fn control(&self, text: &str) -> Result<(), RemoteError> {
        let frames = stream_data_frames(self.ns, self.id, CONTROL_STREAM, &stream_payload(text, &[]));
        frames.into_iter().try_for_each(|frame| self.lent.send(frame))
    }

    /// Runs a statement of these slices, which are numbered from 0 to what calls this. `alone`: it is all of its
    /// transaction.
    pub fn start(&mut self, work: Vec<Work>, declared: Vec<Declared>, alone: bool) -> Result<(), Error> {
        self.ensure_idle()?;
        let (first, next) = (self.next, self.next + work.len() as i64);
        let slices = work.into_iter().zip(first..).map(|(mut work, id)| {
            // Its rows are sent on its own stream.
            if let Work::Write(written) = &mut work
                && let Some(From::Seam(seam)) = &mut written.source
            {
                seam.id = id;
            }
            Slice { id, work }
        });
        let slices = slices.collect();
        let plan = wire::plan::said(slices, declared)?.to_string();
        (self.running, self.arrow, self.stashed, self.ended) = (true, HashMap::new(), VecDeque::new(), HashSet::new());
        (self.unanswered, self.alone, self.first, self.next) = (true, alone, first, next);
        let frame = PlanFrame { ends_transaction: alone, streams: 1, slices: (first..next).collect(), plan };
        Ok(self.control(&frame.text())?)
    }

    /// The remote ignores what is sent on a link that has ended, so an answer would never come.
    fn ensure_idle(&self) -> Result<(), Error> {
        if let Some(failure) = &self.failure {
            return Err(failure.clone());
        }
        if self.over {
            return Err(RemoteError::unexpected("the end of a transaction that goes on").into());
        }
        if self.running {
            return Err(Error::new(ErrorKind::Internal, "a statement on a link that still runs one"));
        }
        Ok(())
    }

    async fn next_event(&mut self) -> Result<Said, Error> {
        match self.stashed.pop_front() {
            Some(said) => Ok(said),
            None => self.receive_event().await,
        }
    }

    async fn receive_event(&mut self) -> Result<Said, Error> {
        let said = self.read_event().await;
        self.failure = said.as_ref().err().cloned();
        let is_first = std::mem::replace(&mut self.unanswered, false);
        match said {
            Err(error) if is_first => {
                let error = self.lent.explain(&self.catalog, error).await;
                self.failure = Some(error.clone());
                Err(error)
            }
            said => said,
        }
    }

    async fn read_event(&mut self) -> Result<Said, Error> {
        loop {
            let Some(Frame { header, body }) = self.frames.recv().await else {
                self.over = true;
                return Err(self.lent.lost().into());
            };
            let stream = header.int("stream").unwrap_or(CONTROL_STREAM);
            let failed = ["exception_type", "exception_message"].iter().any(|key| header.str(key).is_some());
            match header.frame_type() {
                FT_LINK_END => {
                    self.over = true;
                    return if failed { Err(RemoteError::said(&header).into()) } else { Ok(Said::Over) };
                }
                FT_STREAM_CREDIT => *self.credits.entry(stream).or_default() += header.int("n").unwrap_or(0),
                FT_STREAM_END if failed => return Err(RemoteError::said(&header).into()),
                FT_STREAM_END => return Ok(Said::Ended(stream)),
                FT_STREAM_DATA => {
                    let whole = self.partial.entry(stream).or_default();
                    whole.extend_from_slice(&body);
                    if header.bool("fin") != Some(true) {
                        continue;
                    }
                    let payload = self.partial.remove(&stream).expect("just added to");
                    if stream == CONTROL_STREAM {
                        return self.parse_control(&payload);
                    }
                    return self.rows(stream, payload);
                }
                _ => {}
            }
        }
    }

    fn parse_control(&mut self, payload: &[u8]) -> Result<Said, Error> {
        let (said, _) = split_payload(payload).map_err(|e| RemoteError::unexpected(e.message))?;
        if said == CROSSING_DONE {
            return Ok(Said::Done);
        }
        let mut parts = said.splitn(3, '\n');
        match (parts.next(), parts.next(), parts.next()) {
            (Some("ERROR"), Some(kind), Some(message)) => {
                Err(RemoteError::Said { kind: kind.to_owned(), message: message.to_owned() }.into())
            }
            _ => Err(RemoteError::unexpected("an unknown control frame").into()),
        }
    }

    fn rows(&mut self, stream: i64, payload: Vec<u8>) -> Result<Said, Error> {
        let header = payload.len() - split_payload(&payload).map_err(|e| RemoteError::unexpected(e.message))?.1.len();
        let mut arrow = Buffer::from_vec(payload);
        arrow.advance(header);
        let decoder = self.arrow.entry(stream).or_default();
        let mut batches = Vec::new();
        while !arrow.is_empty() {
            batches.extend(decoder.decode(&mut arrow).map_err(RemoteError::unexpected)?);
        }
        Ok(Said::Rows(stream, batches))
    }

    /// The next rows of a slice; `None` at their end. Another frame of them is asked for with each.
    pub async fn next(&mut self, slice: i64) -> Result<Option<Vec<RecordBatch>>, Error> {
        let stream = slice_stream(self.first + slice, false, 0);
        if self.ended.contains(&stream) {
            return Ok(None);
        }
        loop {
            match self.next_event().await? {
                Said::Rows(of, batches) => {
                    self.lent.send(stream_credit(self.ns, self.id, of, 1))?;
                    if of == stream && !batches.is_empty() {
                        return Ok(Some(batches));
                    }
                }
                Said::Ended(of) => {
                    self.ended.insert(of);
                    if of == stream {
                        return Ok(None);
                    }
                }
                Said::Over => {
                    return Err(RemoteError::unexpected("the end of a statement before the end of its rows").into());
                }
                Said::Done => return Err(RemoteError::unexpected("the end of a statement before its rows").into()),
            }
        }
    }

    /// Waits for the statement's end, and lets go of what else it sends.
    pub async fn discard_rest(&mut self) -> Result<(), Error> {
        while self.running {
            match self.next_event().await? {
                Said::Rows(of, _) => self.lent.send(stream_credit(self.ns, self.id, of, 1))?,
                Said::Ended(_) => {}
                Said::Done => self.running = false,
                Said::Over if self.alone => self.running = false,
                Said::Over => {
                    return Err(RemoteError::unexpected("the end of a transaction before it was done").into());
                }
            }
        }
        Ok(())
    }

    /// Sends the rows a slice's seam waits for.
    pub async fn send(&mut self, slice: i64, rows: &[RecordBatch]) -> Result<(), Error> {
        let stream = slice_stream(self.first + slice, true, 0);
        self.credits.insert(stream, DEFAULT_BATCH_CREDITS);
        let failed = |e: arrow::error::ArrowError| Error::invalid(e.to_string());
        let mut writer: Option<StreamWriter<Vec<u8>>> = None;
        let mut sequence = 0;
        for batch in rows {
            let batch = &wire::types::on_wire_batch(batch).map_err(Error::invalid)?;
            let most = frame_rows(batch);
            for offset in (0..batch.num_rows()).step_by(most) {
                while self.credits[&stream] == 0 {
                    let said = self.receive_event().await?;
                    if matches!(said, Said::Over) {
                        return Err(RemoteError::unexpected("the end of a transaction that still writes").into());
                    }
                    self.stashed.push_back(said);
                }
                let part = batch.slice(offset, most.min(batch.num_rows() - offset));
                let writer = match &mut writer {
                    Some(writer) => writer,
                    None => writer.insert(StreamWriter::try_new(Vec::new(), &part.schema()).map_err(failed)?),
                };
                writer.write(&part).map_err(failed)?;
                let arrow = std::mem::take(writer.get_mut());
                let payload = stream_payload(&format!("{sequence} {sequence} {sequence} {}", arrow.len()), &arrow);
                for frame in stream_data_frames(self.ns, self.id, stream, &payload) {
                    self.lent.send(frame)?;
                }
                *self.credits.get_mut(&stream).expect("just read") -= 1;
                sequence += 1;
            }
        }
        Ok(self.lent.send(stream_end(self.ns, self.id, stream))?)
    }

    pub async fn commit(&mut self) -> Result<(), Error> {
        self.ensure_idle()?;
        (self.running, self.unanswered, self.alone) = (true, false, false);
        self.control(CROSSING_COMMIT)?;
        self.discard_rest().await.map_err(|error| match self.lent.is_lost() {
            true => Error::new(
                ErrorKind::Unavailable,
                "the connection to the remote n6k server was lost during COMMIT: what was written there may or may not \
                 be saved",
            ),
            false => error,
        })
    }
}

impl Drop for Link {
    /// What has not been committed is rolled back.
    fn drop(&mut self) {
        self.lent.forget(AnswerTo::Link(self.ns, self.id));
        if !self.over {
            let _ = self.tell(FT_LINK_CANCEL);
        }
        let _ = self.tell(FT_LINK_CLOSE);
    }
}
