//! `TABLESAMPLE` and `USING SAMPLE`. Which rows are given hangs on their places and the seed alone.

use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;

use datafusion::arrow::array::{BooleanArray, UInt32Array};
use datafusion::arrow::compute::{concat_batches, filter_record_batch, take_record_batch};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_common::memory::{ClientMemory, Reservation, RowReservation};
use n6k_fusion_protocol::extension;

use super::{BATCH_ROWS, Batches};
use crate::error::{self, ErrorKind};
use crate::memory::exhausted;

/// What a percentage of rows is taken of at once, as in DuckDB.
const BLOCK: usize = 100_000;
const MOST_ROWS: u64 = 1_000_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum How {
    Rows(usize),
    /// Exactly this share of the rows, which are the bits of one.
    Share(u64),
    /// Each `of` rows after each other by this chance, which are the bits of one.
    Chance {
        share: u64,
        of: usize,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Sample {
    how: How,
    seed: u64,
    /// With its seed, which one that is given none has too.
    pub says: extension::Sample,
}

/// As evenly spread as any, for each `at`.
fn random(seed: u64, at: u64) -> u64 {
    let mixed = seed.wrapping_add((at + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15));
    let mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    mixed ^ (mixed >> 31)
}

impl Sample {
    pub fn read(says: &extension::Sample) -> Result<Self> {
        let wrong = |what: String| Err(error::of(ErrorKind::Invalid, what));
        let seed = says.seed.unwrap_or_else(|| RandomState::new().hash_one(0));
        let Some(size) = says.size.parse::<f64>().ok().filter(|size| *size >= 0.0) else {
            return wrong(format!("a sample of {:?}", says.size));
        };
        if says.percentage && size > 100.0 {
            return wrong(format!("a sample of {size} percent"));
        }
        if !says.percentage && size > MOST_ROWS as f64 {
            return wrong(format!("a sample of more than {MOST_ROWS} rows"));
        }
        let share = (size / 100.0).to_bits();
        let how = match (says.method.to_ascii_lowercase().as_str(), says.percentage) {
            ("reservoir" | "system", false) => How::Rows(size as usize),
            ("reservoir", true) => How::Share(share),
            ("bernoulli", true) => How::Chance { share, of: 1 },
            ("system", true) => How::Chance { share, of: BATCH_ROWS },
            (method, _) => return wrong(format!("a {method} sample of rows, or none there is")),
        };
        Ok(Self { how, seed, says: extension::Sample { seed: Some(seed), ..says.clone() } })
    }

    pub fn sampled(&self, input: Batches, memory: Arc<ClientMemory>) -> Batches {
        let seed = self.seed;
        match self.how {
            How::Chance { share, of } => {
                let chance = f64::from_bits(share);
                let mut before = 0;
                let kept = move |batch: Result<RecordBatch>| {
                    let batch = batch?;
                    let places = before..before + batch.num_rows();
                    before = places.end;
                    let is_kept = |at: usize| (random(seed, (at / of) as u64) as f64) < chance * 2_f64.powi(64);
                    let kept: BooleanArray = places.map(|at| Some(chance >= 1.0 || is_kept(at))).collect();
                    Ok(filter_record_batch(&batch, &kept)?)
                };
                input.map(kept).boxed()
            }
            How::Rows(rows) => {
                let sampled = async move {
                    let mut kept = Kept::new(seed, 0, memory);
                    let mut input = input;
                    while let Some(batch) = input.try_next().await? {
                        kept.add(batch)?;
                        if kept.held() > 2 * rows + BLOCK {
                            kept.keep(rows)?;
                        }
                    }
                    kept.keep(rows)?;
                    Ok::<_, DataFusionError>(futures::stream::iter(kept.batches.into_iter().map(Ok)))
                };
                futures::stream::once(sampled).try_flatten().boxed()
            }
            How::Share(share) => {
                let of =
                    Blocks { seed, share: f64::from_bits(share), input: Some(input), left: None, before: 0, memory };
                futures::stream::try_unfold(of, |mut of| async move {
                    Ok::<_, DataFusionError>(
                        of.next().await?.map(|sampled| (futures::stream::iter(sampled.into_iter().map(Ok)), of)),
                    )
                })
                .try_flatten()
                .boxed()
            }
        }
    }
}

/// Rows, each with a number: those kept have the lowest.
struct Kept {
    seed: u64,
    /// The place of the next.
    next: usize,
    batches: Vec<RecordBatch>,
    numbers: Vec<u64>,
    memory: Arc<ClientMemory>,
    counted: RowReservation,
}

impl Kept {
    fn new(seed: u64, next: usize, memory: Arc<ClientMemory>) -> Self {
        let counted = RowReservation::within(Reservation::new(Arc::clone(&memory)));
        Self { seed, next, batches: Vec::new(), numbers: Vec::new(), memory, counted }
    }

    fn held(&self) -> usize {
        self.numbers.len()
    }

    fn add(&mut self, batch: RecordBatch) -> Result<()> {
        self.counted.add(&batch).map_err(exhausted)?;
        let places = self.next..self.next + batch.num_rows();
        self.next = places.end;
        self.numbers.extend(places.map(|at| random(self.seed, at as u64)));
        self.batches.push(batch);
        Ok(())
    }

    /// In the order they came.
    fn keep(&mut self, rows: usize) -> Result<()> {
        if rows >= self.held() {
            return Ok(());
        }
        let mut places: Vec<usize> = (0..self.held()).collect();
        if rows > 0 {
            places.select_nth_unstable_by_key(rows - 1, |at| (self.numbers[*at], *at));
        }
        places.truncate(rows);
        places.sort_unstable();
        let mut places = places.into_iter().peekable();
        let (mut before, mut batches) = (0, Vec::new());
        let mut numbers = Vec::with_capacity(rows);
        let mut counted = RowReservation::within(Reservation::new(Arc::clone(&self.memory)));
        for batch in self.batches.drain(..) {
            let end = before + batch.num_rows();
            let mut own = Vec::new();
            while let Some(at) = places.next_if(|at| *at < end) {
                numbers.push(self.numbers[at]);
                own.push((at - before) as u32);
            }
            before = end;
            if !own.is_empty() {
                let taken = take_record_batch(&batch, &UInt32Array::from(own))?;
                counted.add(&taken).map_err(exhausted)?;
                batches.push(taken);
            }
        }
        if let [first, _, ..] = &batches[..] {
            let schema = first.schema();
            let whole = concat_batches(&schema, &batches)?;
            batches = (0..whole.num_rows())
                .step_by(BATCH_ROWS)
                .map(|at| whole.slice(at, BATCH_ROWS.min(whole.num_rows() - at)))
                .collect();
            counted = RowReservation::within(Reservation::new(Arc::clone(&self.memory)));
            batches.iter().try_for_each(|batch| counted.add(batch)).map_err(exhausted)?;
        }
        (self.batches, self.numbers, self.counted) = (batches, numbers, counted);
        Ok(())
    }
}

/// Takes `share` of each `BLOCK` rows.
struct Blocks {
    seed: u64,
    share: f64,
    input: Option<Batches>,
    left: Option<RecordBatch>,
    before: usize,
    memory: Arc<ClientMemory>,
}

impl Blocks {
    async fn next(&mut self) -> Result<Option<Vec<RecordBatch>>> {
        let mut kept = Kept::new(self.seed, self.before, Arc::clone(&self.memory));
        while kept.held() < BLOCK {
            let batch = match (self.left.take(), &mut self.input) {
                (Some(left), _) => left,
                (None, Some(input)) => match input.try_next().await? {
                    Some(batch) => batch,
                    None => {
                        self.input = None;
                        break;
                    }
                },
                (None, None) => break,
            };
            let room = BLOCK - kept.held();
            if batch.num_rows() > room {
                self.left = Some(batch.slice(room, batch.num_rows() - room));
            }
            kept.add(batch.slice(0, room.min(batch.num_rows())))?;
        }
        if kept.held() == 0 {
            return Ok(None);
        }
        self.before = kept.next;
        kept.keep((kept.held() as f64 * self.share).round() as usize)?;
        Ok(Some(kept.batches))
    }
}
