//! `PIVOT`, of lists that are aligned.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListArray, RecordBatchOptions, UInt64Array};
use datafusion::arrow::compute::{cast, concat, take};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{DFSchema, ScalarValue, plan_err};
use datafusion::error::Result;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Pivot {
    pub groups: usize,
    pub names: Vec<String>,
    /// Of each aggregate, for a name that is not there.
    pub empty: Vec<ScalarValue>,
}

fn item(field: &Field) -> Result<&FieldRef> {
    match field.data_type() {
        DataType::List(item) => Ok(item),
        other => plan_err!("a pivot is of lists, not {other}"),
    }
}

impl Pivot {
    pub fn schema(&self, input: &DFSchema) -> Result<DFSchema> {
        let given = input.fields();
        if given.len() != self.groups + self.empty.len() + 1 {
            return plan_err!("a pivot of {} columns, not one for each group, aggregate and the names", given.len());
        }
        if !item(&given[given.len() - 1])?.data_type().is_string() {
            return plan_err!("the names of a pivot are text");
        }
        let mut fields: Vec<_> =
            input.iter().take(self.groups).map(|(of, field)| (of.cloned(), Arc::clone(field))).collect();
        for (at, _) in self.names.iter().enumerate() {
            for (aggregate, list) in given[self.groups..given.len() - 1].iter().enumerate() {
                let name = format!("n6k pivot {at} {aggregate}");
                fields.push((None, Arc::new(item(list)?.as_ref().clone().with_name(name).with_nullable(true))));
            }
        }
        DFSchema::new_with_metadata(fields, input.metadata().clone())
    }

    pub fn pivoted(&self, batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
        let list = |at: usize| batch.column(at).as_list::<i32>();
        let names = list(self.groups + self.empty.len());
        let own = cast(names.values(), &DataType::Utf8)?;
        let own = own.as_string::<i32>();
        let mut columns: HashMap<&str, usize> = HashMap::new();
        for (at, name) in self.names.iter().enumerate() {
            columns.insert(name, at);
        }
        // Of each name, where in the lists of each row it is.
        let mut places: Vec<Vec<Option<u64>>> = vec![vec![None; batch.num_rows()]; self.names.len()];
        for row in (0..batch.num_rows()).filter(|row| names.is_valid(*row)) {
            let start = names.value_offsets()[row];
            for at in 0..names.value_length(row) {
                let place = (start + at) as usize;
                if own.is_valid(place)
                    && let Some(column) = columns.get(own.value(place))
                {
                    places[*column][row] = Some(at as u64);
                }
            }
        }
        let aggregates: Vec<(&ListArray, ArrayRef, u64)> = (self.empty.iter().enumerate())
            .map(|(at, empty)| {
                let of = list(self.groups + at);
                if (0..batch.num_rows()).any(|row| of.value_length(row) != names.value_length(row)) {
                    return plan_err!("the lists of a pivot are not as long as each other");
                }
                let empty = cast(&empty.to_array()?, of.values().data_type())?;
                let values = concat(&[of.values().as_ref(), empty.as_ref()])?;
                Ok((of, values, of.values().len() as u64))
            })
            .collect::<Result<_>>()?;
        let mut given: Vec<ArrayRef> = batch.columns()[..self.groups].to_vec();
        for places in &places {
            for (of, values, empty) in &aggregates {
                let at = places.iter().enumerate().map(|(row, place)| match place {
                    Some(place) => of.value_offsets()[row] as u64 + place,
                    None => *empty,
                });
                given.push(take(values, &UInt64Array::from_iter_values(at), None)?);
            }
        }
        let count = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        Ok(RecordBatch::try_new_with_options(Arc::clone(schema), given, &count)?)
    }
}
