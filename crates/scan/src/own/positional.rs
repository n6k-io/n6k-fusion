//! `POSITIONAL JOIN`.

use datafusion::arrow::array::{ArrayRef, new_null_array};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::DFSchema;
use datafusion::error::Result;
use datafusion::logical_expr::JoinType;
use datafusion::logical_expr::builder::build_join_schema;
use futures::{StreamExt, TryStreamExt};

use super::Batches;

pub fn schema(left: &DFSchema, right: &DFSchema) -> Result<DFSchema> {
    build_join_schema(left, right, &JoinType::Full)
}

struct Side {
    rest: Option<Batches>,
    /// Not empty.
    batch: Option<RecordBatch>,
}

impl Side {
    async fn fill(&mut self) -> Result<usize> {
        if self.batch.is_none()
            && let Some(rest) = &mut self.rest
        {
            self.batch = rest.try_next().await?;
            if self.batch.is_none() {
                self.rest = None;
            }
        }
        Ok(self.batch.as_ref().map_or(0, RecordBatch::num_rows))
    }

    fn take(&mut self, rows: usize) -> Option<Vec<ArrayRef>> {
        let batch = self.batch.take()?;
        if rows < batch.num_rows() {
            self.batch = Some(batch.slice(rows, batch.num_rows() - rows));
        }
        Some(batch.slice(0, rows).columns().to_vec())
    }
}

/// The columns of `left`, `width` of them, then those of `right`: NULL for the side that has ended.
pub fn paired(left: Batches, right: Batches, width: usize, schema: SchemaRef) -> Batches {
    let sides = [left, right].map(|rest| Side { rest: Some(rest), batch: None });
    futures::stream::try_unfold(sides, move |[mut left, mut right]| {
        let schema = SchemaRef::clone(&schema);
        async move {
            let rows = match (left.fill().await?, right.fill().await?) {
                (0, 0) => return Ok(None),
                (0, rows) | (rows, 0) => rows,
                (left, right) => left.min(right),
            };
            let (fields, others) = schema.fields().split_at(width);
            let sides = [(&mut left, fields), (&mut right, others)].map(|(side, fields)| {
                let nulls = || fields.iter().map(|field| new_null_array(field.data_type(), rows)).collect();
                side.take(rows).unwrap_or_else(nulls)
            });
            let batch = RecordBatch::try_new(SchemaRef::clone(&schema), sides.concat())?;
            Ok(Some((batch, [left, right])))
        }
    })
    .boxed()
}
