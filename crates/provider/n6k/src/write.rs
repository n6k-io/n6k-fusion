//! Writes to a remote's tables, sent as they came.

use std::sync::Arc;

use arrow::array::{Array, AsArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Int64Type, Schema};
use arrow::record_batch::RecordBatch;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_common::memory::RowReservation;
use n6k_fusion_common::types::{Type, to_substrait};
use n6k_fusion_common::wire::plan::{From, Work, Written as Writes};
use n6k_fusion_protocol::extension::{Seam, Verb};
use n6k_fusion_protocol::plan;
use n6k_fusion_protocol::provider::{Change, Declared, Error, MERGE_ACTION, Rows, Source, Write, Written};

use crate::client::RemoteError;
use crate::{Begun, fitted, served};

/// A slice of a statement that writes.
pub struct Part {
    writes: Writes,
    /// What its seam waits for.
    rows: Option<Vec<RecordBatch>>,
    /// How many of them there are.
    count: u64,
    /// Counts them.
    _kept: RowReservation,
}

pub async fn write(on: &mut Begun, change: Change) -> Result<Written, Error> {
    let Change { mut write, mut declared, source, continues, more } = change;
    on.grants().check(&write)?;
    on.check_options(&plan::walk_write(&mut write, &declared)?)?;
    name_returned_types(on, &mut write)?;
    let (mut rows, mut kept, mut count) = (None, RowReservation::default(), 0);
    let source = match source {
        None => None,
        Some(Source::Plan(mut relation)) => {
            let mut refused = None;
            let uses = plan::walk_relation(&mut relation, &declared, on.asked(&mut refused))?;
            refused.map_or(Ok(()), Err)?;
            on.check_options(&uses)?;
            Some(From::Relation(relation))
        }
        Some(Source::Rows(mut given)) => {
            let types =
                given.schema.fields().iter().map(|field| Type::try_from(field.as_ref()).map(|of| to_substrait(&of)));
            let types = types.collect::<Result<_, _>>()?;
            let mut batches = Vec::new();
            while let Some(batch) = given.batches.try_next().await? {
                kept.add(&batch)?;
                count += batch.num_rows() as u64;
                batches.push(batch);
            }
            rows = Some(batches);
            Some(From::Seam(Seam { id: 0, ordered: true, types }))
        }
    };
    on.rename(&mut declared);
    let returning = write.returning();
    let part = Part { writes: Writes { write, declared: declared.clone(), source }, rows, count, _kept: kept };
    if !(continues || more) {
        return run(on, vec![part], declared, returning).await;
    }
    // Each is of rows a client found by their ids, or new ones: it is told of as many before they are written.
    if returning || part.rows.is_none() {
        let what = "n6k-fusion does not serve this MERGE of a remote n6k server's table";
        return Err(Error::not_implemented(what));
    }
    if !continues {
        on.on.parts.clear();
    }
    on.on.parts.push(part);
    if more {
        return Ok(Written::Count(count));
    }
    let mut parts = std::mem::take(&mut on.on.parts);
    // Rows leave before others take their place.
    parts.sort_by_key(|part| match part.writes.write.verb {
        Verb::Delete => 0,
        Verb::Update => 1,
        _ => 2,
    });
    let of = parts.iter().map(|part| part.count).sum::<u64>();
    match run(on, parts, declared, false).await? {
        Written::Count(written) if written == of => Ok(Written::Count(count)),
        // What was said of those before cannot be taken back.
        Written::Count(written) => Err(RemoteError::unexpected(format!("{written} rows written of {of}")).into()),
        Written::Rows(_) => Err(RemoteError::unexpected("rows in place of a count").into()),
    }
}

/// The remote refuses a write that names another type than its own.
fn name_returned_types(on: &Begun, write: &mut Write) -> Result<(), Error> {
    let own = on.listed.columns.get(&(write.schema.clone(), write.table.clone())).map_or(&[][..], Vec::as_slice);
    for (name, of) in write.returning.iter().zip(&mut write.returning_types) {
        let Some(column) = own.iter().find(|column| column.name == *name) else { continue };
        if column.unsupported.is_some() {
            let what = format!("n6k-fusion cannot return {name:?}, whose type is not supported");
            return Err(Error::not_implemented(what));
        }
        *of = column.remote.clone();
    }
    debug_assert!(!write.merge || write.returning.last().is_none_or(|last| last == MERGE_ACTION));
    Ok(())
}

/// Runs a statement: how many rows it wrote, or, for one that `returns` them, those.
async fn run(on: &Begun, parts: Vec<Part>, declared: Vec<Declared>, returns: bool) -> Result<Written, Error> {
    let mut link = on.on.lock_link_for_write().await?;
    let (work, rows): (Vec<_>, Vec<_>) =
        parts.into_iter().map(|part| (Work::Write(Box::new(part.writes)), (part.rows, part._kept))).unzip();
    link.start(work, declared, false)?;
    let mut count = 0;
    let (mut columns, mut batches, mut kept) = (None, Vec::new(), RowReservation::default());
    for (slice, (rows, _kept)) in (0..).zip(rows) {
        // The remote takes a slice's rows only once it has answered the one before.
        if let Some(rows) = rows {
            link.send(slice, &rows).await?;
        }
        while let Some(answer) = link.next(slice).await? {
            for batch in answer {
                if !returns {
                    count += counted(&batch)?;
                    continue;
                }
                let batch = match &columns {
                    Some(columns) => fitted(&batch, columns)?,
                    None => {
                        let (first, batch) = served(batch)?;
                        columns = Some(first);
                        batch
                    }
                };
                kept.add(&batch)?;
                batches.push(batch);
            }
        }
    }
    link.discard_rest().await?;
    if !returns {
        let count = u64::try_from(count).map_err(|_| RemoteError::unexpected(format!("{count} rows written")))?;
        return Ok(Written::Count(count));
    }
    let schema = columns.map_or_else(|| Arc::new(Schema::empty()), |columns| Arc::clone(columns.arrow()));
    let batches = futures::stream::iter(batches).map(move |batch| {
        let _ = &kept;
        Ok(batch)
    });
    Ok(Written::Rows(Rows { schema, batches: batches.boxed() }))
}

fn counted(batch: &RecordBatch) -> Result<i64, Error> {
    let [counts] = batch.columns() else {
        return Err(RemoteError::unexpected("a count that is not one column").into());
    };
    let counts = cast(counts, &DataType::Int64).map_err(RemoteError::unexpected)?;
    if counts.null_count() > 0 {
        return Err(RemoteError::unexpected("a count that is null").into());
    }
    Ok(counts.as_primitive::<Int64Type>().values().iter().sum())
}
