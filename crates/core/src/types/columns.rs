use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, StringArray};
use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};

use super::definition::strict;
use super::{ColumnError, Type, TypeError};
use crate::unsupported::{label, reason};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub data_type: Type,
    pub nullable: bool,
    /// Why it may not be read as it is, where its own type is not supported: it is then held as text (`unsupported`).
    pub unsupported: Option<TypeError>,
}

/// The name of `UNSUPPORTED`.
pub const UNSUPPORTED_NAME: &str = "n6k_unsupported";

/// What the client is told a column is that is not supported: in DuckDB's own serialization, a `VARCHAR` by the name
/// `n6k_unsupported`. The client does not drop a cast of that to a `VARCHAR`.
pub const UNSUPPORTED: &str = "ZAAZZQABZAABZQAPbjZrX3Vuc3VwcG9ydGVk/////w==";

impl Column {
    pub fn new(name: impl Into<String>, data_type: Type, nullable: bool) -> Self {
        Self { name: name.into(), data_type, nullable, unsupported: None }
    }

    /// One of the type its owner calls `named`, held as text.
    pub fn only_as_text(name: impl Into<String>, named: impl Into<String>, nullable: bool) -> Self {
        Self { unsupported: Some(TypeError::OnlyAsText(named.into())), ..Self::new(name, Type::Text, nullable) }
    }

    /// An error if its values cannot be made of the text it is held as.
    pub fn writable(&self) -> Result<(), ColumnError> {
        match self.unsupported.clone() {
            Some(TypeError::OnlyAsText(named)) => Err(self.wrong(TypeError::Unsupported(named))),
            Some(error) => Err(self.wrong(error)),
            None => Ok(()),
        }
    }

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
        let field = |c: &Column| {
            let field = c.data_type.field(&c.name, c.nullable);
            match &c.unsupported {
                Some(reason) => field.with_metadata(label(&c.name, reason)),
                None => field,
            }
        };
        let arrow = Arc::new(Schema::new(columns.iter().map(field).collect::<Vec<_>>()));
        Self { columns: columns.into(), arrow }
    }

    /// Those of a table, which is served though some of its columns may not be read as they are, or at all.
    pub fn of_table(schema: &Schema) -> Self {
        let columns = schema.fields().iter().map(|field| match Type::try_from(field.as_ref()) {
            Ok(data_type) => Column::new(field.name(), data_type, field.is_nullable()),
            // How an extension type is stored is not its text.
            Err(error)
                if field.extension_type_name().is_some() || !can_cast_types(field.data_type(), &DataType::Utf8) =>
            {
                let named = match error {
                    TypeError::Unsupported(named) => named,
                    error => error.to_string(),
                };
                Column {
                    unsupported: Some(TypeError::Unsupported(named)),
                    ..Column::new(field.name(), Type::Text, true)
                }
            }
            Err(_) => Column::only_as_text(field.name(), field.data_type().to_string(), field.is_nullable()),
        });
        Self::new(columns.collect())
    }

    /// An error for the first that may not be read as it is.
    pub fn supported(self) -> Result<Self, ColumnError> {
        self.columns.iter().try_for_each(Column::writable)?;
        Ok(self)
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

    /// The schema, as an Arrow stream begins.
    pub fn ipc(&self) -> Vec<u8> {
        let marked =
            self.arrow.fields().iter().zip(self.columns.iter()).map(|(field, column)| match column.unsupported {
                Some(_) => Arc::new(field.as_ref().clone().with_metadata(HashMap::from([
                    ("ARROW:extension:name".to_owned(), "n6k.duckdb_type".to_owned()),
                    ("ARROW:extension:metadata".to_owned(), UNSUPPORTED.to_owned()),
                ]))),
                None => Arc::clone(field),
            });
        let marked = Schema::new(marked.collect::<Vec<_>>());
        let mut writer = StreamWriter::try_new(Vec::new(), &marked).expect("every type has an Arrow form");
        std::mem::take(writer.get_mut())
    }

    /// `batch` as these, by place. Any it has after them are left out.
    pub fn fit(&self, batch: &RecordBatch) -> Result<RecordBatch, ColumnError> {
        let given = batch.schema_ref();
        let fitted = self.columns.iter().enumerate().map(|(at, column)| {
            let values = batch.columns().get(at).ok_or_else(|| column.wrong(TypeError::Missing))?;
            let fitted = match &column.unsupported {
                // No text holds it, and it is never read: only which are NULL.
                Some(TypeError::Unsupported(_)) => {
                    let empty = StringArray::from(vec![""; values.len()]);
                    Arc::new(StringArray::new(empty.offsets().clone(), empty.values().clone(), values.logical_nulls()))
                }
                Some(_) => as_text(values).ok_or_else(|| column.wrong(TypeError::DoesNotFit(Type::Text)))?,
                None => column.data_type.fit_of(given.field(at), values).map_err(|e| column.wrong(e))?,
            };
            if !column.nullable && fitted.logical_null_count() > 0 {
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

fn as_text(values: &ArrayRef) -> Option<ArrayRef> {
    strict(values, &DataType::Utf8)
}

impl TryFrom<&Schema> for Columns {
    type Error = ColumnError;

    fn try_from(schema: &Schema) -> Result<Self, ColumnError> {
        let columns = schema.fields().iter().map(|field| {
            if let Some(ColumnError { error, .. }) = reason(field) {
                return Ok(Column {
                    unsupported: Some(error),
                    ..Column::new(field.name(), Type::Text, field.is_nullable())
                });
            }
            let data_type =
                Type::try_from(field.as_ref()).map_err(|error| ColumnError { column: field.name().clone(), error })?;
            Ok(Column::new(field.name(), data_type, field.is_nullable()))
        });
        Ok(Self::new(columns.collect::<Result<_, _>>()?))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{FixedSizeBinaryArray, Int32Array, Int64Array, NullArray};
    use datafusion::arrow::compute::cast;

    use datafusion::arrow::datatypes::Field;

    use super::*;

    fn columns(of: &[(&str, &str, bool)]) -> Columns {
        let column = |(name, data_type, nullable): &(&str, &str, bool)| {
            Column::new(*name, data_type.parse().unwrap(), *nullable)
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
        let schema =
            Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("took", DataType::Float16, true)]);
        let error = Columns::try_from(&schema).unwrap_err();
        assert_eq!(error.column, "took");
        assert!(matches!(error.error, TypeError::Unsupported(_)), "{error}");
    }

    #[test]
    fn unsupported_columns_of_a_table_are_held_as_text() {
        let marked = Field::new("u", DataType::FixedSizeBinary(1), false)
            .with_metadata(HashMap::from([("ARROW:extension:name".to_owned(), "arrow.uuid".to_owned())]));
        let schema = Schema::new(vec![Field::new("half", DataType::Float16, true), marked]);
        let columns = Columns::of_table(&schema);
        let reasons = [TypeError::OnlyAsText("Float16".to_owned()), TypeError::Unsupported("arrow.uuid".to_owned())];
        assert_eq!(columns.iter().map(|c| c.unsupported.clone().unwrap()).collect::<Vec<_>>(), reasons);
        let halves = cast(&StringArray::from(vec![Some("1.5"), None]), &DataType::Float16).unwrap();
        let unreadable =
            FixedSizeBinaryArray::try_from_sparse_iter_with_size([Some([7u8]), None].into_iter(), 1).unwrap();
        let made = columns.fit(&batch(vec![halves, Arc::new(unreadable)])).unwrap();
        assert_eq!(made.column(0).as_ref(), &StringArray::from(vec![Some("1.5"), None]) as &dyn Array);
        assert_eq!(made.column(1).logical_nulls().unwrap().iter().collect::<Vec<_>>(), [true, false]);
        assert_eq!(
            columns.supported().unwrap_err().to_string(),
            "column \"half\": Float16 is not a type n6k-fusion supports"
        );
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
        let never = columns(&[("a", "NULL", false)]).fit(&batch(vec![Arc::new(NullArray::new(1))]));
        assert_eq!(never.unwrap_err(), of("a", TypeError::Null));
    }

    #[test]
    fn rows_of_no_columns_are_counted() {
        assert_eq!(columns(&[]).fit(&batch(vec![Arc::new(NullArray::new(3))])).unwrap().num_rows(), 3);
    }
}
