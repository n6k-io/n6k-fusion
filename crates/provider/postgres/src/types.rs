//! How Postgres columns are served: each column's Arrow type, the cast it is read through, and the
//! decoding of Postgres's binary values into Arrow.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int16Array, Int32Array, Int64Array, ListArray, RecordBatch, RecordBatchOptions, StringArray,
    Time64MicrosecondArray, TimestampMicrosecondArray,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Field, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, SchemaRef,
    Time64MicrosecondType, TimeUnit, TimestampMicrosecondType,
};
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result};
use n6k_fusion_core::types::{self, Columns, Decimal, Float, Int};
use tokio_postgres::types::private::BytesMut;
use tokio_postgres::types::{FromSql, IsNull, Kind, ToSql, Type};
use tokio_postgres::{Client, Row};

/// 2000-01-01, Postgres's epoch, from 1970-01-01.
const EPOCH_DAYS: i32 = 10_957;
const EPOCH_MICROS: i64 = 946_684_800_000_000;

#[derive(Clone, Debug)]
pub struct Column {
    pub name: String,
    /// Its table's oid and its number there, as Postgres describes result columns.
    pub origin: (u32, i16),
    pub data_type: types::Type,
    /// Its own type, without a length: a cast to `varchar(3)` would cut a value that assignment refuses.
    pub pg_type: String,
    /// The Postgres type the column is cast to wherever it is read; `None` where it is read as it is. A domain
    /// over a scalar type always has one, even where Arrow holds its values.
    pub cast: Option<&'static str>,
    /// A numeric served as a double, which may not hold all its digits.
    pub narrows: bool,
    /// Served as text but left a uuid in Postgres: `sql::cast_uuids` casts it where that matters.
    pub uuid: bool,
    pub nullable: bool,
}

impl Column {
    /// The cast that assigns to it. Postgres keeps 15 digits of a double cast straight to a numeric, and all in its text.
    pub fn assigned_as(&self) -> String {
        if self.narrows { format!("text::{}", self.pg_type) } else { self.pg_type.clone() }
    }
}

/// The columns of each `(schema, table)` served.
pub type Tables = HashMap<(String, String), Vec<Column>>;

/// As they are served.
pub fn served(columns: &[Column]) -> Columns {
    let column =
        |c: &Column| types::Column { name: c.name.clone(), data_type: c.data_type.clone(), nullable: c.nullable };
    Columns::new(columns.iter().map(column).collect())
}

pub struct Described {
    pub schema: String,
    pub name: String,
    pub columns: Vec<Column>,
    /// Empty without one.
    pub primary_key: Vec<String>,
    pub unique_keys: Vec<Vec<String>>,
    /// Whether a row's `ctid` tells it from every other: not where a table has others beneath it.
    pub row_ids: bool,
}

/// Those named, or all the user may read.
const TABLES: &str = "
SELECT c.oid, n.nspname::text, c.relname::text,
       c.relkind = 'r' AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits h WHERE h.inhparent = c.oid)
FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND CASE
  WHEN $1::text[] IS NOT NULL THEN (n.nspname::text, c.relname::text) IN (SELECT * FROM unnest($1::text[], $2::text[]))
  ELSE NOT c.relispartition AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
       AND pg_catalog.has_schema_privilege(n.oid, 'USAGE') AND pg_catalog.has_table_privilege(c.oid, 'SELECT')
  END
ORDER BY n.nspname, c.relname";

/// A domain is described by its base type.
const COLUMNS: &str = "
SELECT a.attname::text,
       a.attnotnull,
       t.typtype = 'd',
       CASE WHEN b.typnamespace = 'pg_catalog'::regnamespace THEN b.typname::text ELSE '' END,
       CASE WHEN t.typtype = 'd' THEN t.typtypmod ELSE a.atttypmod END,
       a.attrelid,
       a.attnum,
       pg_catalog.format_type(a.atttypid, -1)
FROM pg_catalog.pg_attribute a
JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
JOIN pg_catalog.pg_type b ON b.oid = CASE WHEN t.typtype = 'd' THEN t.typbasetype ELSE t.oid END
WHERE a.attrelid = ANY($1) AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attrelid, a.attnum";

const KEYS: &str = "
SELECT i.indisprimary, array_agg(a.attname::text ORDER BY k.n), i.indrelid
FROM pg_catalog.pg_index i
CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, n)
JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
WHERE i.indrelid = ANY($1) AND i.indisunique AND i.indisvalid AND i.indimmediate
  AND i.indpred IS NULL AND i.indexprs IS NULL AND k.n <= i.indnkeyatts
GROUP BY i.indexrelid, i.indisprimary, i.indrelid
ORDER BY i.indexrelid";

fn column(row: &Row) -> Column {
    let base: String = row.get(3);
    let uuid = base == "uuid";
    let (data_type, cast) = if uuid { (types::Type::Text, None) } else { type_of(&base, row.get(4)) };
    Column {
        name: row.get(0),
        origin: (row.get(5), row.get(6)),
        narrows: base == "numeric" && data_type == types::Type::Float(Float::F64),
        data_type,
        pg_type: row.get(7),
        cast: cast.or_else(|| if row.get(2) { base_name(&base) } else { None }),
        uuid,
        nullable: !row.get::<_, bool>(1),
    }
}

/// `asked` (`(schema, table)`), or all the user may read, in three queries however many they are. Those that are not
/// there or have no columns are left out.
pub async fn describe(
    client: &Client,
    asked: Option<&[(String, String)]>,
) -> Result<Vec<Described>, tokio_postgres::Error> {
    let (schemas, names): (Option<Vec<&str>>, Option<Vec<&str>>) =
        asked.map(|asked| asked.iter().map(|(s, t)| (s.as_str(), t.as_str())).unzip()).unzip();
    let tables = client.query(TABLES, &[&schemas, &names]).await?;
    let oids: Vec<u32> = tables.iter().map(|row| row.get(0)).collect();
    let mut columns: HashMap<u32, Vec<Column>> = HashMap::new();
    for row in client.query(COLUMNS, &[&oids]).await? {
        columns.entry(row.get(5)).or_default().push(column(&row));
    }
    let mut keys: HashMap<u32, (Vec<String>, Vec<Vec<String>>)> = HashMap::new();
    for row in client.query(KEYS, &[&oids]).await? {
        let (primary, unique) = keys.entry(row.get(2)).or_default();
        if row.get(0) {
            *primary = row.get(1);
        } else {
            unique.push(row.get(1));
        }
    }
    let described = tables.iter().filter_map(|row| {
        let oid: u32 = row.get(0);
        let (primary_key, unique_keys) = keys.remove(&oid).unwrap_or_default();
        let columns = columns.remove(&oid)?;
        Some(Described { schema: row.get(1), name: row.get(2), columns, primary_key, unique_keys, row_ids: row.get(3) })
    });
    Ok(described.collect())
}

/// What Postgres calls the type `encode` gives values of `data_type`.
pub fn sent_as(data_type: &DataType) -> CodecResult<String> {
    if let DataType::List(item) = data_type {
        return Ok(format!("{}[]", sent_as(item.data_type())?));
    }
    let array = encode(&datafusion::arrow::array::new_empty_array(data_type))?.data_type;
    match array.kind() {
        Kind::Array(element) => Ok(element.name().to_owned()),
        _ => Err(format!("{array} is not an array")),
    }
}

/// The one `encode` takes that is nearest. A timestamp finer than Postgres's may then not fit.
pub fn sendable(of: &types::Type) -> types::Type {
    use types::Type;
    match of {
        Type::Int(Int::I8 | Int::U8) => Type::Int(Int::I16),
        Type::Int(Int::U16) => Type::Int(Int::I32),
        Type::Int(Int::U32) => Type::Int(Int::I64),
        Type::Int(Int::U64) => Type::Decimal(Decimal::new(20, 0).expect("a size there is")),
        Type::Timestamp(_) => Type::Timestamp(TimeUnit::Microsecond),
        Type::List(item) => Type::List(Box::new(sendable(item))),
        Type::Boolean
        | Type::Int(Int::I16 | Int::I32 | Int::I64)
        | Type::Float(_)
        | Type::Decimal(_)
        | Type::Text
        | Type::Binary
        | Type::Date
        | Type::Time
        | Type::TimestampTz => of.clone(),
    }
}

/// Whether Postgres has the type, as far as that is known: it takes `TIMESTAMP_NS` for its own, and rounds.
pub fn has(data_type: &DataType) -> bool {
    types::Type::try_from(&Field::new("", data_type.clone(), true)).map_or(true, |of| sendable(&of) == of)
}

/// `value` as a type Postgres has, if one holds it.
pub fn exactly(value: &ScalarValue) -> Result<Option<ScalarValue>> {
    let held = value.to_array()?;
    let nearest = sendable(&types::Type::try_from(&Field::new("", held.data_type().clone(), true))?);
    let fitted = types::Type::Int(Int::I64).fit(&held).ok().filter(|_| held.data_type().is_integer());
    let fitted = fitted.or_else(|| nearest.fit(&held).ok());
    fitted.map(|fitted| ScalarValue::try_from_array(&fitted, 0)).transpose()
}

/// What a Postgres type is served as, and the cast that gets it there.
fn type_of(base: &str, modifier: i32) -> (types::Type, Option<&'static str>) {
    use types::Type;
    let text = (Type::Text, Some("text"));
    if let Some(element) = base.strip_prefix('_') {
        return match type_of(element, modifier) {
            (item, None) => (Type::List(Box::new(item)), None),
            _ => text,
        };
    }
    let of = match base {
        "bool" => Type::Boolean,
        "int2" => Type::Int(Int::I16),
        "int4" => Type::Int(Int::I32),
        "int8" => Type::Int(Int::I64),
        "float4" => Type::Float(Float::F32),
        "float8" => Type::Float(Float::F64),
        "text" | "varchar" => Type::Text,
        "bytea" => Type::Binary,
        "date" => Type::Date,
        "time" => Type::Time,
        "timestamp" => Type::Timestamp(TimeUnit::Microsecond),
        "timestamptz" => Type::TimestampTz,
        "numeric" => match decimal(modifier) {
            Some(decimal) => Type::Decimal(decimal),
            None => return (Type::Float(Float::F64), Some("double precision")),
        },
        _ => return text,
    };
    (of, None)
}

/// `numeric(p, s)`'s modifier is `((p << 16) | s) + 4`, with `s` in 11 bits, signed.
fn decimal(modifier: i32) -> Option<Decimal> {
    let packed = modifier.checked_sub(4).filter(|m| *m >= 0)?;
    let precision = (packed >> 16) & 0xffff;
    let scale = ((packed & 0x7ff) ^ 1024) - 1024;
    Decimal::new(precision.try_into().ok()?, scale.try_into().ok()?)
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

/// The first columns of `rows` as `schema`, by position. A value Arrow cannot hold is an error naming its column.
pub fn decode_rows(rows: &[Row], schema: &SchemaRef, tables: &Tables) -> Result<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    // Rows can have no columns: only their count matters.
    if rows.is_empty() || schema.fields().is_empty() {
        let empty = schema.fields().iter().map(|f| datafusion::arrow::array::new_empty_array(f.data_type())).collect();
        return Ok(RecordBatch::try_new_with_options(Arc::clone(schema), empty, &options)?);
    }
    let sent = rows[0].columns();
    if sent.len() < schema.fields().len() {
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
            let wanted = types::Type::try_from(field.as_ref());
            wanted.and_then(|wanted| wanted.fit(&array)).map_err(|e| in_column(e.to_string()))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options)?)
}

type CodecResult<T> = Result<T, String>;

fn fixed<const N: usize>(raw: &[u8]) -> CodecResult<[u8; N]> {
    raw.try_into().map_err(|_| format!("{} bytes where {N} were expected", raw.len()))
}

fn each<T>(values: &[Option<&[u8]>], one: impl Fn(&[u8]) -> CodecResult<T>) -> CodecResult<Vec<Option<T>>> {
    values.iter().map(|v| v.map(&one).transpose()).collect()
}

fn text(raw: &[u8]) -> CodecResult<&str> {
    std::str::from_utf8(raw).map_err(|e| e.to_string())
}

/// `wanted` decides only how a numeric is held; every other type has one Arrow form.
fn decode(sent: &Type, wanted: &DataType, values: &[Option<&[u8]>]) -> CodecResult<ArrayRef> {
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
            let strings = values.iter().map(|v| v.map(text).transpose()).collect::<CodecResult<Vec<_>>>()?;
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
fn date(days: i32) -> CodecResult<i32> {
    match days {
        i32::MAX => Ok(i32::MAX),
        i32::MIN => Ok(-i32::MAX),
        _ => days.checked_add(EPOCH_DAYS).ok_or_else(|| "a date out of range".to_owned()),
    }
}

fn timestamp(micros: i64) -> CodecResult<i64> {
    match micros {
        i64::MAX => Ok(i64::MAX),
        i64::MIN => Ok(-i64::MAX),
        _ => micros.checked_add(EPOCH_MICROS).ok_or_else(|| "a timestamp out of range".to_owned()),
    }
}

fn decode_numerics(wanted: &DataType, values: &[Option<&[u8]>]) -> CodecResult<ArrayRef> {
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

fn numeric_parts(raw: &[u8]) -> CodecResult<Numeric> {
    let word = |i: usize| -> CodecResult<[u8; 2]> { fixed(raw.get(2 * i..2 * i + 2).ok_or("a truncated numeric")?) };
    let negative = match u16::from_be_bytes(word(2)?) {
        0x0000 => false,
        0x4000 => true,
        0xC000 => return Err("NaN, which a DECIMAL cannot hold".to_owned()),
        _ => return Err("an infinite numeric, which a DECIMAL cannot hold".to_owned()),
    };
    let count = u16::from_be_bytes(word(0)?) as usize;
    Ok(Numeric {
        negative,
        digits: (0..count).map(|i| word(4 + i).map(i16::from_be_bytes)).collect::<CodecResult<_>>()?,
        weight: i32::from(i16::from_be_bytes(word(1)?)),
    })
}

fn numeric(raw: &[u8], scale: u32) -> CodecResult<i128> {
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

fn numeric_to_f64(raw: &[u8]) -> CodecResult<f64> {
    let parts = numeric_parts(raw)?;
    let digits: String = parts.digits.iter().map(|d| format!("{d:04}")).collect();
    let exponent = 4 * (parts.weight + 1 - parts.digits.len() as i32);
    let sign = if parts.negative { "-" } else { "" };
    format!("{sign}0{digits}e{exponent}").parse().map_err(|e| format!("{e}"))
}

/// Binary arrays: dimensions, flags, element type; per dimension its length and lower bound; then each
/// element's length (-1 for null) and bytes.
fn decode_lists(element: &Type, wanted: &DataType, values: &[Option<&[u8]>]) -> CodecResult<ArrayRef> {
    let truncated = || "a truncated array".to_owned();
    let int = |raw: &[u8], at: usize| -> CodecResult<i32> {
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

/// An array parameter, as Postgres reads it.
#[derive(Debug)]
pub struct Encoded {
    pub data_type: Type,
    bytes: Vec<u8>,
}

impl Encoded {
    pub fn size(&self) -> usize {
        self.bytes.len()
    }
}

impl ToSql for Encoded {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(&self.bytes);
        Ok(IsNull::No)
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    tokio_postgres::types::to_sql_checked!();
}

/// `values` as one Postgres array of their type.
pub fn encode(values: &dyn Array) -> CodecResult<Encoded> {
    fn each<'a, T>(
        values: impl Iterator<Item = Option<T>> + 'a,
        one: impl Fn(T) -> CodecResult<Vec<u8>> + 'a,
    ) -> Box<dyn Iterator<Item = CodecResult<Option<Vec<u8>>>> + 'a> {
        Box::new(values.map(move |v| v.map(&one).transpose()))
    }
    macro_rules! big_endian {
        ($type:ty) => {
            each(values.as_primitive::<$type>().iter(), |v| Ok(v.to_be_bytes().to_vec()))
        };
    }
    let (data_type, element, items) = match values.data_type() {
        DataType::Boolean => {
            (Type::BOOL_ARRAY, Type::BOOL, each(values.as_boolean().iter(), |v| Ok(vec![u8::from(v)])))
        }
        DataType::Int16 => (Type::INT2_ARRAY, Type::INT2, big_endian!(Int16Type)),
        DataType::Int32 => (Type::INT4_ARRAY, Type::INT4, big_endian!(Int32Type)),
        DataType::Int64 => (Type::INT8_ARRAY, Type::INT8, big_endian!(Int64Type)),
        DataType::Float32 => (Type::FLOAT4_ARRAY, Type::FLOAT4, big_endian!(Float32Type)),
        DataType::Float64 => (Type::FLOAT8_ARRAY, Type::FLOAT8, big_endian!(Float64Type)),
        DataType::Utf8 => {
            (Type::TEXT_ARRAY, Type::TEXT, each(values.as_string::<i32>().iter(), |v| Ok(v.as_bytes().to_vec())))
        }
        DataType::Binary => {
            (Type::BYTEA_ARRAY, Type::BYTEA, each(values.as_binary::<i32>().iter(), |v| Ok(v.to_vec())))
        }
        DataType::Date32 => (
            Type::DATE_ARRAY,
            Type::DATE,
            each(values.as_primitive::<Date32Type>().iter(), |v| Ok(postgres_date(v)?.to_be_bytes().to_vec())),
        ),
        DataType::Time64(TimeUnit::Microsecond) => (Type::TIME_ARRAY, Type::TIME, big_endian!(Time64MicrosecondType)),
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            let moments = values.as_primitive::<TimestampMicrosecondType>().iter();
            let items = each(moments, |v| Ok(postgres_timestamp(v)?.to_be_bytes().to_vec()));
            match zone {
                Some(_) => (Type::TIMESTAMPTZ_ARRAY, Type::TIMESTAMPTZ, items),
                None => (Type::TIMESTAMP_ARRAY, Type::TIMESTAMP, items),
            }
        }
        DataType::Decimal128(_, scale) => {
            let scale = u32::try_from(*scale).map_err(|_| format!("a decimal of scale {scale}"))?;
            let items = each(values.as_primitive::<Decimal128Type>().iter(), move |v| Ok(postgres_numeric(v, scale)));
            (Type::NUMERIC_ARRAY, Type::NUMERIC, items)
        }
        other => return Err(format!("n6k-fusion does not write {other} values")),
    };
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
    Ok(Encoded { data_type, bytes })
}

fn postgres_date(days: i32) -> CodecResult<i32> {
    match days {
        i32::MAX => Ok(i32::MAX),
        days if days == -i32::MAX => Ok(i32::MIN),
        _ => days.checked_sub(EPOCH_DAYS).ok_or_else(|| "a date out of range".to_owned()),
    }
}

fn postgres_timestamp(micros: i64) -> CodecResult<i64> {
    match micros {
        i64::MAX => Ok(i64::MAX),
        micros if micros == -i64::MAX => Ok(i64::MIN),
        _ => micros.checked_sub(EPOCH_MICROS).ok_or_else(|| "a timestamp out of range".to_owned()),
    }
}

/// `value / 10^scale`, in base 10000 around the decimal point.
fn postgres_numeric(value: i128, scale: u32) -> Vec<u8> {
    let digits = value.unsigned_abs().to_string();
    let places = scale as usize;
    let digits = format!("{digits:0>width$}", width = places + 1);
    let (whole, fraction) = digits.split_at(digits.len() - places);
    let whole = format!("{}{whole}", "0".repeat((4 - whole.len() % 4) % 4));
    let fraction = format!("{fraction}{}", "0".repeat((4 - fraction.len() % 4) % 4));
    let groups: Vec<i16> = format!("{whole}{fraction}")
        .as_bytes()
        .chunks(4)
        .map(|g| g.iter().fold(0, |n, d| n * 10 + i16::from(d - b'0')))
        .collect();
    let leading = groups.iter().take_while(|g| **g == 0).count();
    let trailing = groups[leading..].iter().rev().take_while(|g| **g == 0).count();
    let kept = &groups[leading..groups.len() - trailing];
    let weight = (whole.len() / 4) as i16 - 1 - leading as i16;
    let mut raw = Vec::new();
    raw.extend((kept.len() as i16).to_be_bytes());
    raw.extend(if kept.is_empty() { 0 } else { weight }.to_be_bytes());
    raw.extend(if value < 0 { 0x4000u16 } else { 0 }.to_be_bytes());
    raw.extend((scale as i16).to_be_bytes());
    kept.iter().for_each(|g| raw.extend(g.to_be_bytes()));
    raw
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{TimestampNanosecondArray, UInt64Array};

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
    fn numerics_round_trip() {
        let max = 10i128.pow(38) - 1;
        for scale in [0, 1, 3, 4, 5, 8, 37] {
            for value in [0, 1, -1, 9999, 10_000, 10_001, 123_456_789, -100_000_000, max, -max] {
                assert_eq!(numeric(&postgres_numeric(value, scale), scale), Ok(value), "{value} at {scale}");
            }
        }
    }

    #[test]
    fn moments_round_trip() {
        for days in [0, -1, 10_957, i32::MAX, -i32::MAX] {
            assert_eq!(postgres_date(days).and_then(date), Ok(days));
        }
        for micros in [0, -1, EPOCH_MICROS, i64::MAX, -i64::MAX] {
            assert_eq!(postgres_timestamp(micros).and_then(timestamp), Ok(micros));
        }
    }

    #[test]
    fn sent_exactly_or_not_at_all() {
        let sent = |values: ArrayRef| {
            let of = types::Type::try_from(&Field::new("", values.data_type().clone(), true)).unwrap();
            sendable(&of).fit(&values).map(|values| encode(&values).unwrap().data_type)
        };
        assert_eq!(sent(Arc::new(UInt64Array::from(vec![u64::MAX]))), Ok(Type::NUMERIC_ARRAY));
        assert_eq!(sent(Arc::new(TimestampNanosecondArray::from(vec![1000]))), Ok(Type::TIMESTAMP_ARRAY));
        assert!(sent(Arc::new(TimestampNanosecondArray::from(vec![1]))).is_err());
    }

    #[test]
    fn decimals_by_modifier() {
        let modifier = |p: i32, s: i32| ((p << 16) | (s & 0x7ff)) + 4;
        assert_eq!(decimal(modifier(12, 4)), Decimal::new(12, 4));
        assert_eq!(decimal(modifier(38, 0)), Decimal::new(38, 0));
        assert_eq!(decimal(modifier(39, 0)), None);
        assert_eq!(decimal(modifier(3, -2)), None);
        assert_eq!(decimal(modifier(2, 5)), None);
        assert_eq!(decimal(-1), None);
    }
}
