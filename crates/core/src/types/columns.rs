use std::sync::Arc;

use datafusion::arrow::array::new_null_array;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};

use super::{Cast, ColumnError, Type, TypeError};
use crate::database::schema_ipc;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub data_type: Type,
    pub nullable: bool,
}

impl Column {
    fn wrong(&self, error: TypeError) -> ColumnError {
        ColumnError { column: self.name.clone(), error }
    }
}

#[derive(Clone, Debug)]
pub struct Columns {
    columns: Arc<[Column]>,
    arrow: SchemaRef,
}

impl Columns {
    pub fn new(columns: Vec<Column>) -> Self {
        let field = |c: &Column| Field::new(&c.name, DataType::from(&c.data_type), c.nullable);
        let arrow = Arc::new(Schema::new(columns.iter().map(field).collect::<Vec<_>>()));
        Self { columns: columns.into(), arrow }
    }

    pub fn iter(&self) -> impl Iterator<Item = &Column> {
        self.columns.iter()
    }

    pub fn get(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|column| column.name == name)
    }

    pub fn arrow(&self) -> &SchemaRef {
        &self.arrow
    }

    pub fn ipc(&self) -> Result<Vec<u8>, ArrowError> {
        schema_ipc(&self.arrow)
    }

    /// `batch` as these, by place. Any it has after them are left out.
    pub fn fit(&self, batch: &RecordBatch) -> Result<RecordBatch, ColumnError> {
        let given = batch.schema_ref();
        let fitted = self.columns.iter().enumerate().map(|(at, column)| {
            let values = batch.columns().get(at).ok_or_else(|| column.wrong(TypeError::Missing))?;
            let fitted = match values.data_type() {
                DataType::Null => Ok(new_null_array(&(&column.data_type).into(), values.len())),
                _ => Type::try_from(given.field(at))
                    .and_then(|from| Cast::new(&from, &column.data_type))
                    .and_then(|cast| cast.apply(values)),
            };
            let fitted = fitted.map_err(|e| column.wrong(e))?;
            if !column.nullable && fitted.null_count() > 0 {
                return Err(column.wrong(TypeError::Null));
            }
            Ok(fitted)
        });
        let fitted = fitted.collect::<Result<Vec<_>, _>>()?;
        let count = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        Ok(RecordBatch::try_new_with_options(Arc::clone(&self.arrow), fitted, &count)
            .expect("each column is of its type, and as long as the batch"))
    }
}

impl TryFrom<&Schema> for Columns {
    type Error = ColumnError;

    fn try_from(schema: &Schema) -> Result<Self, ColumnError> {
        let columns = schema.fields().iter().map(|field| {
            let data_type =
                Type::try_from(field.as_ref()).map_err(|error| ColumnError { column: field.name().clone(), error })?;
            Ok(Column { name: field.name().clone(), data_type, nullable: field.is_nullable() })
        });
        Ok(Self::new(columns.collect::<Result<_, _>>()?))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Array, ArrayRef, Int32Array, Int64Array, NullArray};
    use datafusion::arrow::datatypes::TimeUnit;

    use super::*;

    fn columns(of: &[(&str, &str, bool)]) -> Columns {
        let column = |(name, data_type, nullable): &(&str, &str, bool)| Column {
            name: (*name).to_owned(),
            data_type: data_type.parse().unwrap(),
            nullable: *nullable,
        };
        Columns::new(of.iter().map(column).collect())
    }

    fn batch(values: Vec<ArrayRef>) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable(
            values.into_iter().enumerate().map(|(at, values)| (format!("c{at}"), values, true)),
        )
        .unwrap()
    }

    #[test]
    fn unsupported_column_is_named() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("took", DataType::Duration(TimeUnit::Second), true),
        ]);
        let error = Columns::try_from(&schema).unwrap_err();
        assert_eq!(error.column, "took");
        assert!(matches!(error.error, TypeError::Unsupported(_)), "{error}");
    }

    #[test]
    fn schema_is_of_the_types_own_layouts() {
        let given = Schema::new(vec![Field::new("name", DataType::LargeUtf8, false)]);
        let served = Columns::try_from(&given).unwrap();
        assert_eq!(**served.arrow(), Schema::new(vec![Field::new("name", DataType::Utf8, false)]));
        assert_eq!(served.get("name").unwrap().data_type, Type::Text);
        assert!(served.get("other").is_none());
    }

    #[test]
    fn fits_by_place() {
        let to = columns(&[("a", "INTEGER", false), ("b", "VARCHAR", true)]);
        let values = |first| -> Vec<ArrayRef> {
            vec![Arc::new(Int64Array::from(vec![first])), Arc::new(NullArray::new(1)), Arc::new(NullArray::new(1))]
        };
        let made = to.fit(&batch(values(Some(1)))).unwrap();
        assert_eq!(made.schema_ref(), to.arrow());
        assert_eq!(made.column(0).as_ref(), &Int32Array::from(vec![1]) as &dyn Array);
        assert_eq!(made.column(1).null_count(), 1);

        let wrong = |values| to.fit(&batch(values)).unwrap_err();
        let of = |column: &str, error| ColumnError { column: column.to_owned(), error };
        assert_eq!(wrong(values(Some(1 << 40))), of("a", TypeError::DoesNotFit("INTEGER".parse().unwrap())));
        assert_eq!(wrong(values(None)), of("a", TypeError::Null));
        assert_eq!(wrong(values(Some(1))[..1].to_vec()), of("b", TypeError::Missing));
    }

    #[test]
    fn rows_of_no_columns_are_counted() {
        assert_eq!(columns(&[]).fit(&batch(vec![Arc::new(NullArray::new(3))])).unwrap().num_rows(), 3);
    }
}
