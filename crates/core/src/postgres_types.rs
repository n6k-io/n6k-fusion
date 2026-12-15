//! How Postgres columns are served: each column's Arrow type, the cast it is read through, and the
//! decoding of Postgres's binary values into Arrow.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array, Int16Array,
    Int32Array, Int64Array, ListArray, RecordBatch, RecordBatchOptions, StringArray, Time64MicrosecondArray,
    TimestampMicrosecondArray,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::error::{DataFusionError, Result};
use tokio_postgres::types::{FromSql, Kind, Type};
use tokio_postgres::{Client, Row};

const MAX_DECIMAL_DIGITS: i32 = 38;
/// 2000-01-01, Postgres's epoch, from 1970-01-01.
const EPOCH_DAYS: i32 = 10_957;
const EPOCH_MICROS: i64 = 946_684_800_000_000;

#[derive(Clone, Debug)]
pub struct Column {
    pub name: String,
    /// Its table's oid and its number there, as Postgres describes result columns.
    pub origin: (u32, i16),
    pub data_type: DataType,
    /// The Postgres type the column is cast to wherever it is read; `None` where Arrow holds its values.
    pub cast: Option<&'static str>,
    /// Served as text but left a uuid in Postgres: `postgres_plan` casts it where that matters.
    pub uuid: bool,
    pub nullable: bool,
}

/// The columns of each `(schema, table)` served.
pub type Tables = HashMap<(String, String), Vec<Column>>;

pub fn arrow_schema(columns: &[Column]) -> SchemaRef {
    Arc::new(Schema::new(
        columns.iter().map(|c| Field::new(&c.name, c.data_type.clone(), c.nullable)).collect::<Vec<_>>(),
    ))
}

/// A domain is described by its base type.
const COLUMNS: &str = "
SELECT a.attname::text,
       a.attnotnull,
       t.typtype = 'd',
       CASE WHEN b.typnamespace = 'pg_catalog'::regnamespace THEN b.typname::text ELSE '' END,
       CASE WHEN t.typtype = 'd' THEN t.typtypmod ELSE a.atttypmod END,
       c.oid,
       a.attnum
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
JOIN pg_catalog.pg_type b ON b.oid = CASE WHEN t.typtype = 'd' THEN t.typbasetype ELSE t.oid END
WHERE n.nspname::text = $1 AND c.relname::text = $2 AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
ORDER BY a.attnum";

/// `None` when there is no such table.
pub async fn columns(client: &Client, schema: &str, table: &str) -> Result<Option<Vec<Column>>, tokio_postgres::Error> {
    let rows = client.query(COLUMNS, &[&schema, &table]).await?;
    let columns: Vec<Column> = rows
        .iter()
        .map(|row| {
            let base: String = row.get(3);
            let uuid = base == "uuid";
            let (data_type, cast) = if uuid { (DataType::Utf8, None) } else { served(&base, row.get(4)) };
            Column {
                name: row.get(0),
                origin: (row.get(5), row.get(6)),
                data_type,
                cast: cast.or_else(|| if row.get(2) { base_name(&base) } else { None }),
                uuid,
                nullable: !row.get::<_, bool>(1),
            }
        })
        .collect();
    Ok((!columns.is_empty()).then_some(columns))
}

/// The Arrow type a Postgres type is served as, and the cast that gets it there.
fn served(base: &str, modifier: i32) -> (DataType, Option<&'static str>) {
    let text = (DataType::Utf8, Some("text"));
    if let Some(element) = base.strip_prefix('_') {
        return match served(element, modifier) {
            (data_type, None) => (DataType::List(Arc::new(Field::new("item", data_type, true))), None),
            _ => text,
        };
    }
    let data_type = match base {
        "bool" => DataType::Boolean,
        "int2" => DataType::Int16,
        "int4" => DataType::Int32,
        "int8" => DataType::Int64,
        "float4" => DataType::Float32,
        "float8" => DataType::Float64,
        "text" | "varchar" => DataType::Utf8,
        "bytea" => DataType::Binary,
        "date" => DataType::Date32,
        "time" => DataType::Time64(TimeUnit::Microsecond),
        "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "timestamptz" => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        "numeric" => match decimal(modifier) {
            Some(decimal) => decimal,
            None => return (DataType::Float64, Some("double precision")),
        },
        _ => return text,
    };
    (data_type, None)
}

/// `numeric(p, s)`'s modifier is `((p << 16) | s) + 4`, with `s` in 11 bits, signed.
fn decimal(modifier: i32) -> Option<DataType> {
    let packed = modifier.checked_sub(4).filter(|m| *m >= 0)?;
    let precision = (packed >> 16) & 0xffff;
    let scale = ((packed & 0x7ff) ^ 1024) - 1024;
    (precision <= MAX_DECIMAL_DIGITS && (0..=precision).contains(&scale))
        .then_some(DataType::Decimal128(precision as u8, scale as i8))
}

fn base_name(base: &str) -> Option<&'static str> {
    Some(match base {
        "bool" => "boolean",
        "int2" => "smallint",
        "int4" => "integer",
        "int8" => "bigint",
        "float4" => "real",
        "float8" => "double precision",
        "numeric" => "numeric",
        "text" | "varchar" => "text",
        "bytea" => "bytea",
        "date" => "date",
        "time" => "time",
        "timestamp" => "timestamp",
        "timestamptz" => "timestamptz",
        "uuid" => "uuid",
        _ => return None,
    })
}

struct Raw<'a>(&'a [u8]);

impl<'a> FromSql<'a> for Raw<'a> {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw))
    }

    fn accepts(_: &Type) -> bool {
        true
    }
}

/// `rows` as `schema`, by position. A value Arrow cannot hold is an error naming its column.
pub fn decode_rows(rows: &[Row], schema: &SchemaRef, tables: &Tables) -> Result<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    // A plan needing no columns is sent as `SELECT 1`.
    if rows.is_empty() || schema.fields().is_empty() {
        let empty = schema.fields().iter().map(|f| datafusion::arrow::array::new_empty_array(f.data_type())).collect();
        return Ok(RecordBatch::try_new_with_options(Arc::clone(schema), empty, &options)?);
    }
    let sent = rows[0].columns();
    if sent.len() != schema.fields().len() {
        return Err(DataFusionError::Execution(format!(
            "postgres sent {} columns for {}",
            sent.len(),
            schema.fields().len()
        )));
    }
    let columns = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let in_column = |e: String| {
                let origin = sent[i].table_oid().zip(sent[i].column_id());
                let served = tables.values().flatten().find(|c| Some(c.origin) == origin);
                DataFusionError::Execution(format!("column {:?}: {e}", served.map_or(field.name(), |c| &c.name)))
            };
            let values = rows
                .iter()
                .map(|row| row.try_get::<_, Option<Raw<'_>>>(i).map(|v| v.map(|v| v.0)))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| in_column(e.to_string()))?;
            let array = decode(sent[i].type_(), field.data_type(), &values).map_err(in_column)?;
            if array.data_type() == field.data_type() {
                return Ok(array);
            }
            let strict = CastOptions { safe: false, ..Default::default() };
            cast_with_options(&array, field.data_type(), &strict).map_err(|e| in_column(e.to_string()))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options)?)
}

type Decoded<T> = Result<T, String>;

fn fixed<const N: usize>(raw: &[u8]) -> Decoded<[u8; N]> {
    raw.try_into().map_err(|_| format!("{} bytes where {N} were expected", raw.len()))
}

fn each<T>(values: &[Option<&[u8]>], one: impl Fn(&[u8]) -> Decoded<T>) -> Decoded<Vec<Option<T>>> {
    values.iter().map(|v| v.map(&one).transpose()).collect()
}

fn text(raw: &[u8]) -> Decoded<&str> {
    std::str::from_utf8(raw).map_err(|e| e.to_string())
}

/// `wanted` decides only how a numeric is held; every other type has one Arrow form.
fn decode(sent: &Type, wanted: &DataType, values: &[Option<&[u8]>]) -> Decoded<ArrayRef> {
    if let Kind::Array(element) = sent.kind() {
        let wanted = match wanted {
            DataType::List(field) => field.data_type(),
            other => other,
        };
        return decode_lists(element, wanted, values);
    }
    Ok(match *sent {
        Type::BOOL => Arc::new(BooleanArray::from(each(values, |v| Ok(fixed::<1>(v)? != [0]))?)),
        Type::INT2 => Arc::new(Int16Array::from(each(values, |v| Ok(i16::from_be_bytes(fixed(v)?)))?)),
        Type::INT4 => Arc::new(Int32Array::from(each(values, |v| Ok(i32::from_be_bytes(fixed(v)?)))?)),
        Type::INT8 => Arc::new(Int64Array::from(each(values, |v| Ok(i64::from_be_bytes(fixed(v)?)))?)),
        Type::FLOAT4 => Arc::new(Float32Array::from(each(values, |v| Ok(f32::from_be_bytes(fixed(v)?)))?)),
        Type::FLOAT8 => Arc::new(Float64Array::from(each(values, |v| Ok(f64::from_be_bytes(fixed(v)?)))?)),
        Type::NUMERIC => decode_numerics(wanted, values)?,
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UNKNOWN => {
            let strings = values.iter().map(|v| v.map(text).transpose()).collect::<Decoded<Vec<_>>>()?;
            Arc::new(StringArray::from(strings))
        }
        Type::UUID => Arc::new(StringArray::from(each(values, |v| Ok(uuid(fixed(v)?)))?)),
        Type::BYTEA => Arc::new(BinaryArray::from_iter(values.iter().copied())),
        Type::DATE => Arc::new(Date32Array::from(each(values, |v| date(i32::from_be_bytes(fixed(v)?)))?)),
        Type::TIME => Arc::new(Time64MicrosecondArray::from(each(values, |v| Ok(i64::from_be_bytes(fixed(v)?)))?)),
        Type::TIMESTAMP | Type::TIMESTAMPTZ => {
            let moments = each(values, |v| timestamp(i64::from_be_bytes(fixed(v)?)))?;
            let array = TimestampMicrosecondArray::from(moments);
            if *sent == Type::TIMESTAMPTZ { Arc::new(array.with_timezone("UTC")) } else { Arc::new(array) }
        }
        _ => return Err(format!("n6k-fusion does not read {sent} values")),
    })
}

fn uuid(bytes: [u8; 16]) -> String {
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!("{}-{}-{}-{}-{}", &hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..])
}

/// DuckDB's infinities are the largest value and its negation.
fn date(days: i32) -> Decoded<i32> {
    match days {
        i32::MAX => Ok(i32::MAX),
        i32::MIN => Ok(-i32::MAX),
        _ => days.checked_add(EPOCH_DAYS).ok_or_else(|| "a date out of range".to_owned()),
    }
}

fn timestamp(micros: i64) -> Decoded<i64> {
    match micros {
        i64::MAX => Ok(i64::MAX),
        i64::MIN => Ok(-i64::MAX),
        _ => micros.checked_add(EPOCH_MICROS).ok_or_else(|| "a timestamp out of range".to_owned()),
    }
}

fn decode_numerics(wanted: &DataType, values: &[Option<&[u8]>]) -> Decoded<ArrayRef> {
    let (precision, scale) = match wanted {
        DataType::Decimal128(precision, scale) => (*precision, *scale),
        wanted if wanted.is_integer() => (38, 0),
        _ => return Ok(Arc::new(Float64Array::from(each(values, numeric_to_f64)?))),
    };
    let places = u32::try_from(scale).map_err(|_| format!("a numeric of scale {scale}"))?;
    let array = Decimal128Array::from(each(values, |v| numeric(v, places))?)
        .with_precision_and_scale(precision, scale)
        .map_err(|e| e.to_string())?;
    array.validate_decimal_precision(precision).map_err(|e| e.to_string())?;
    Ok(Arc::new(array))
}

struct Numeric {
    negative: bool,
    /// Base 10000, the first worth `10000^weight`.
    digits: Vec<i16>,
    weight: i32,
}

fn numeric_parts(raw: &[u8]) -> Decoded<Numeric> {
    let word = |i: usize| -> Decoded<[u8; 2]> { fixed(raw.get(2 * i..2 * i + 2).ok_or("a truncated numeric")?) };
    let negative = match u16::from_be_bytes(word(2)?) {
        0x0000 => false,
        0x4000 => true,
        0xC000 => return Err("NaN, which a DECIMAL cannot hold".to_owned()),
        _ => return Err("an infinite numeric, which a DECIMAL cannot hold".to_owned()),
    };
    let count = u16::from_be_bytes(word(0)?) as usize;
    Ok(Numeric {
        negative,
        digits: (0..count).map(|i| word(4 + i).map(i16::from_be_bytes)).collect::<Decoded<_>>()?,
        weight: i32::from(i16::from_be_bytes(word(1)?)),
    })
}

fn numeric(raw: &[u8], scale: u32) -> Decoded<i128> {
    let too_big = || "a numeric of more than 38 digits".to_owned();
    let parts = numeric_parts(raw)?;
    let mut total: i128 = 0;
    for (i, digit) in parts.digits.iter().enumerate() {
        let exponent = 4 * (parts.weight - i as i32) + scale as i32;
        let digit = i128::from(*digit);
        let term = if exponent >= 0 {
            10i128.checked_pow(exponent as u32).and_then(|p| p.checked_mul(digit)).ok_or_else(too_big)?
        } else {
            let divisor = 10i128.checked_pow(exponent.unsigned_abs()).ok_or_else(too_big)?;
            if digit % divisor != 0 {
                return Err(format!("a numeric with more than {scale} decimal places"));
            }
            digit / divisor
        };
        total = total.checked_add(term).ok_or_else(too_big)?;
    }
    Ok(if parts.negative { -total } else { total })
}

fn numeric_to_f64(raw: &[u8]) -> Decoded<f64> {
    let parts = numeric_parts(raw)?;
    let digits: String = parts.digits.iter().map(|d| format!("{d:04}")).collect();
    let exponent = 4 * (parts.weight + 1 - parts.digits.len() as i32);
    let sign = if parts.negative { "-" } else { "" };
    format!("{sign}0{digits}e{exponent}").parse().map_err(|e| format!("{e}"))
}

/// Binary arrays: dimensions, flags, element type; per dimension its length and lower bound; then each
/// element's length (-1 for null) and bytes.
fn decode_lists(element: &Type, wanted: &DataType, values: &[Option<&[u8]>]) -> Decoded<ArrayRef> {
    let truncated = || "a truncated array".to_owned();
    let int = |raw: &[u8], at: usize| -> Decoded<i32> {
        Ok(i32::from_be_bytes(fixed(raw.get(at..at + 4).ok_or_else(truncated)?)?))
    };
    let mut elements: Vec<Option<&[u8]>> = Vec::new();
    let mut lengths = Vec::with_capacity(values.len());
    for value in values {
        let Some(raw) = *value else {
            lengths.push(0);
            continue;
        };
        let count = match int(raw, 0)? {
            0 => 0,
            1 => usize::try_from(int(raw, 12)?).map_err(|_| truncated())?,
            dimensions => return Err(format!("an array of {dimensions} dimensions; n6k-fusion reads one")),
        };
        let mut at = 20;
        for _ in 0..count {
            let length = int(raw, at)?;
            at += 4;
            if length < 0 {
                elements.push(None);
                continue;
            }
            let end = at + length as usize;
            elements.push(Some(raw.get(at..end).ok_or_else(truncated)?));
            at = end;
        }
        lengths.push(count);
    }
    let items = decode(element, wanted, &elements)?;
    let field = Arc::new(Field::new("item", items.data_type().clone(), true));
    let nulls = NullBuffer::from(values.iter().map(Option::is_some).collect::<Vec<_>>());
    ListArray::try_new(field, OffsetBuffer::from_lengths(lengths), items, Some(nulls))
        .map(|a| Arc::new(a) as ArrayRef)
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire(negative: bool, weight: i16, digits: &[i16]) -> Vec<u8> {
        let mut raw = Vec::new();
        raw.extend((digits.len() as u16).to_be_bytes());
        raw.extend(weight.to_be_bytes());
        raw.extend(if negative { 0x4000u16 } else { 0 }.to_be_bytes());
        raw.extend(0u16.to_be_bytes());
        digits.iter().for_each(|d| raw.extend(d.to_be_bytes()));
        raw
    }

    #[test]
    fn numerics() {
        assert_eq!(numeric(&wire(false, 0, &[]), 2), Ok(0));
        assert_eq!(numeric(&wire(true, 1, &[1, 2345, 6700]), 2), Ok(-1_234_567));
        assert_eq!(numeric(&wire(false, -1, &[5]), 4), Ok(5));
        assert_eq!(numeric(&wire(false, 2, &[3]), 0), Ok(300_000_000));
        assert!(numeric(&wire(false, -1, &[5]), 2).is_err());
        assert!(numeric(&wire(false, 10, &[1]), 0).is_err());
        assert_eq!(numeric_to_f64(&wire(true, 1, &[1, 2345, 6700])), Ok(-12345.67));
        assert_eq!(numeric_to_f64(&wire(false, 0, &[])), Ok(0.0));
    }

    #[test]
    fn decimals_by_modifier() {
        let modifier = |p: i32, s: i32| ((p << 16) | (s & 0x7ff)) + 4;
        assert_eq!(decimal(modifier(12, 4)), Some(DataType::Decimal128(12, 4)));
        assert_eq!(decimal(modifier(38, 0)), Some(DataType::Decimal128(38, 0)));
        assert_eq!(decimal(modifier(39, 0)), None);
        assert_eq!(decimal(modifier(3, -2)), None);
        assert_eq!(decimal(modifier(2, 5)), None);
        assert_eq!(decimal(-1), None);
    }
}
