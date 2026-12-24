//! A link's streams: their numbering, and the frames that carry them.

use arrow_array::{Array, RecordBatch};

use crate::frame::*;
use crate::provider::Error;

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
pub fn parse_plan_frame(header: &str) -> Result<Option<PlanFrame>, Error> {
    let Some(body) = header.strip_prefix(PLAN_PREFIX) else {
        return Ok(None);
    };
    let mut parts = body.splitn(4, '\n');
    let bad = || Error::invalid("malformed PLAN frame");
    let ends_transaction = match parts.next() {
        Some("0") => false,
        Some("1") => true,
        _ => return Err(bad()),
    };
    let streams = parts.next().ok_or_else(bad)?.parse().map_err(|_| bad())?;
    let slices: Vec<i64> =
        parts.next().ok_or_else(bad)?.split(',').map(|s| s.parse().map_err(|_| bad())).collect::<Result<_, _>>()?;
    if !(1..=MAX_STREAMS as i64).contains(&streams) {
        return Err(Error::invalid(format!("a plan has 1 to {MAX_STREAMS} streams, not {streams}")));
    }
    if slices.len() > MAX_STREAMS {
        return Err(Error::invalid(format!("a plan has at most {MAX_STREAMS} slices")));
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

/// Whether a stream carries rows near → far (a seam), rather than far → near.
pub fn carries_rows_to_far(stream: i64) -> bool {
    stream > CONTROL_STREAM && ((stream - 1) >> 16) & 1 == 1
}

/// A stream frame's `(header, Arrow IPC)`.
pub fn split_payload(payload: &[u8]) -> Result<(&str, &[u8]), Error> {
    let bad = || Error::invalid("malformed stream frame");
    let length = u32::from_le_bytes(payload.get(..4).ok_or_else(bad)?.try_into().map_err(|_| bad())?) as usize;
    let header = std::str::from_utf8(payload.get(4..4 + length).ok_or_else(bad)?).map_err(|_| bad())?;
    Ok((header, &payload[4 + length..]))
}

pub fn stream_credit(ns: i64, link: i64, stream: i64, n: i64) -> Vec<u8> {
    let header = [("t", FT_STREAM_CREDIT), ("ns", ns), ("link", link), ("stream", stream), ("n", n)];
    encode(header.into_iter().map(|(key, value)| (key, value.into())).collect(), &[])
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
