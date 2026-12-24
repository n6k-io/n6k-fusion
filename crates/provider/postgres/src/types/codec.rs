//! Postgres's binary values, from and to Arrow.

use std::sync::Arc;

use arrow::array::{Array, RecordBatch, RecordBatchOptions, new_empty_array};
use arrow::datatypes::{DataType, SchemaRef};
use n6k_fusion_common::types::Type;
use n6k_fusion_protocol::provider::{Error, ErrorKind};
use tokio_postgres::Row;
use tokio_postgres::types::private::BytesMut;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type as PgType};

use super::{Tables, decode, in_postgres, type_of};

struct Raw<'a>(&'a [u8]);

impl<'a> FromSql<'a> for Raw<'a> {
    fn from_sql(_: &PgType, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw))
    }

    fn accepts(_: &PgType) -> bool {
        true
    }
}

fn wrong(error: arrow::error::ArrowError) -> Error {
    Error::new(ErrorKind::Internal, error.to_string())
}

/// The first columns of `rows` as `schema`, by position. A value Arrow cannot hold is an error naming its column.
pub fn decode_rows(rows: &[Row], schema: &SchemaRef, tables: &Tables) -> Result<RecordBatch, Error> {
    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    // Rows can have no columns: only their count matters.
    if rows.is_empty() || schema.fields().is_empty() {
        let empty = schema.fields().iter().map(|f| new_empty_array(f.data_type())).collect();
        return RecordBatch::try_new_with_options(Arc::clone(schema), empty, &options).map_err(wrong);
    }
    let sent = rows[0].columns();
    if sent.len() < schema.fields().len() {
        return Err(Error::new(
            ErrorKind::Other,
            format!("postgres sent {} columns for {}", sent.len(), schema.fields().len()),
        ));
    }
    let columns = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let in_column = |e: String| {
                let origin = sent[i].table_oid().zip(sent[i].column_id());
                let served = tables.values().flat_map(|table| &table.columns).find(|c| Some(c.origin) == origin);
                Error::new(ErrorKind::Other, format!("column {:?}: {e}", served.map_or(field.name(), |c| &c.name)))
            };
            let values = rows
                .iter()
                .map(|row| row.try_get::<_, Option<Raw<'_>>>(i).map(|v| v.map(|v| v.0)))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| in_column(e.to_string()))?;
            let array = decode(sent[i].type_(), field.data_type(), &values).map_err(in_column)?;
            let wanted = Type::try_from(field.as_ref());
            wanted.and_then(|wanted| wanted.fit(&array)).map_err(|e| in_column(e.to_string()))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options).map_err(wrong)
}

pub type CodecResult<T> = Result<T, String>;

pub fn fixed<const N: usize>(raw: &[u8]) -> CodecResult<[u8; N]> {
    raw.try_into().map_err(|_| format!("{} bytes where {N} were expected", raw.len()))
}

pub fn each<T>(values: &[Option<&[u8]>], one: impl Fn(&[u8]) -> CodecResult<T>) -> CodecResult<Vec<Option<T>>> {
    values.iter().map(|v| v.map(&one).transpose()).collect()
}

/// An array parameter, as Postgres reads it.
#[derive(Debug)]
pub struct Encoded {
    pub data_type: PgType,
    bytes: Vec<u8>,
}

impl Encoded {
    pub fn size(&self) -> usize {
        self.bytes.len()
    }
}

impl ToSql for Encoded {
    fn to_sql(&self, _: &PgType, out: &mut BytesMut) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(&self.bytes);
        Ok(IsNull::No)
    }

    fn accepts(_: &PgType) -> bool {
        true
    }

    tokio_postgres::types::to_sql_checked!();
}

/// The values of one array, as Postgres reads each.
pub struct Items<'a> {
    array: PgType,
    element: PgType,
    values: Box<dyn Iterator<Item = CodecResult<Option<Vec<u8>>>> + 'a>,
}

impl<'a> Items<'a> {
    pub fn new<T>(
        (array, element): (PgType, PgType),
        values: impl Iterator<Item = Option<T>> + 'a,
        one: impl Fn(T) -> CodecResult<Vec<u8>> + 'a,
    ) -> Self {
        Self { array, element, values: Box::new(values.map(move |v| v.map(&one).transpose())) }
    }
}

pub fn not_written<T>(held: &DataType) -> CodecResult<T> {
    Err(format!("n6k-fusion does not write {held} values"))
}

/// `values`, of a type their Arrow type alone tells, as one Postgres array of it.
pub fn encode_plain(values: &dyn Array) -> CodecResult<Encoded> {
    let of = type_of(values.data_type())?;
    encode(values, &of)
}

/// `values`, of type `of`, as one Postgres array of it.
pub fn encode(values: &dyn Array, of: &Type) -> CodecResult<Encoded> {
    let held = values.data_type();
    if of.storage() != *held {
        return not_written(held);
    }
    let Items { array, element, values: items } = in_postgres(of).encode(values)?;
    let length = |n: usize| i32::try_from(n).map(i32::to_be_bytes).map_err(|_| "more than Postgres takes".to_owned());
    let mut bytes = Vec::new();
    bytes.extend(i32::from(!values.is_empty()).to_be_bytes());
    bytes.extend(i32::from(values.null_count() > 0).to_be_bytes());
    bytes.extend(element.oid().to_be_bytes());
    if !values.is_empty() {
        bytes.extend(length(values.len())?);
        bytes.extend(1i32.to_be_bytes());
    }
    for item in items {
        match item? {
            Some(item) => {
                bytes.extend(length(item.len())?);
                bytes.extend(item);
            }
            None => bytes.extend((-1i32).to_be_bytes()),
        }
    }
    length(bytes.len())?;
    Ok(Encoded { data_type: array, bytes })
}
