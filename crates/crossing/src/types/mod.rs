//! A `Type` in a plan. Each has a file of its own, as in `n6k_fusion_core::types`.

mod bignum;
mod binary;
mod bit;
mod boolean;
mod date;
mod date64;
mod decimal;
mod duration;
mod enumeration;
mod float;
mod geometry;
mod int;
mod interval;
mod json;
mod list;
mod map;
mod null;
mod structure;
mod text;
mod time;
mod timestamp;
mod timestamp_tz;
mod timetz;
mod union;
mod uuid;

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, RecordBatch};
use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion_substrait::substrait::proto::r#type::{UserDefined, parameter::Parameter};
use serde_json::{Value as Json, json};

use n6k_fusion_core::types::{Columns, Type, TypeError, UNSUPPORTED};

trait InPlan {
    /// As a client says it.
    fn said(&self) -> Json;

    /// As DataFusion's reader takes it.
    fn readable(&self) -> Json {
        self.said()
    }

    /// What a client that has no such type calls it; `None` if every client has it.
    fn to_client(&self) -> Option<Type> {
        None
    }

    /// What its values are sent to a client and from it as; `None` if as they are.
    fn on_wire(&self) -> Option<Type> {
        None
    }

    /// DuckDB's serialization of it, in base64, where a client is told the type in a field's metadata.
    fn duckdb_type(&self) -> Option<String> {
        None
    }

    /// An error if a client would not hold all of `values` exactly.
    fn sent(&self, _values: &ArrayRef) -> Result<(), TypeError> {
        Ok(())
    }

    /// A value of it, in an array of one, as a literal Substrait has; `None` if it goes as its text.
    fn literal(&self, _value: &ArrayRef) -> Option<Json> {
        None
    }
}

fn in_plan(of: &Type) -> &dyn InPlan {
    match of {
        Type::Null => &null::Null,
        Type::Boolean => &boolean::Boolean,
        Type::Int(int) => int,
        Type::BigNum => &bignum::BigNum,
        Type::Float(float) => float,
        Type::Decimal(size) => size,
        Type::Text => &text::Text,
        Type::Binary => &binary::Binary,
        Type::Bit => &bit::Bit,
        Type::Date => &date::Date,
        Type::Date64 => &date64::Date64,
        Type::Time => &time::Time,
        Type::TimeTz => &timetz::TimeTz,
        Type::Timestamp(unit) => unit,
        Type::TimestampTz => &timestamp_tz::TimestampTz,
        Type::Duration(duration) => duration,
        Type::Interval => &interval::Interval,
        Type::Uuid => &uuid::Uuid,
        Type::Json => &json::JsonText,
        Type::Enum(labels) => labels,
        Type::Geometry => &geometry::Geometry,
        Type::List(item) => item,
        Type::Map(map) => map,
        Type::Struct(fields) => fields,
        Type::Union(members) => members,
    }
}

pub fn said(of: &Type) -> Json {
    in_plan(of).said()
}

pub fn readable(of: &Type) -> Json {
    in_plan(of).readable()
}

/// An error for the first column of `batch` with a value a client would not hold exactly. A client names them by place.
pub fn check_sent(batch: &RecordBatch) -> Result<(), String> {
    for (at, (field, values)) in batch.schema().fields().iter().zip(batch.columns()).enumerate() {
        let wrong = |error: TypeError| format!("column {} of the result: {error}, which holds microseconds", at + 1);
        let of = Type::try_from(field.as_ref()).map_err(wrong)?;
        sent(&of, values).map_err(wrong)?;
    }
    Ok(())
}

fn sent(of: &Type, values: &ArrayRef) -> Result<(), TypeError> {
    in_plan(of).sent(values)
}

pub fn to_client(of: &Type) -> Option<Type> {
    in_plan(of).to_client()
}

pub fn on_wire(of: &Type) -> Option<Type> {
    in_plan(of).on_wire()
}

pub use enumeration::of_duckdb_type;

/// A table's columns as a client reads them, as an Arrow stream begins.
pub fn ipc(columns: &Columns) -> Vec<u8> {
    let fields = columns.arrow().fields().iter().zip(columns.iter()).map(|(field, column)| {
        let told = match column.unsupported {
            Some(_) => Some(UNSUPPORTED.to_owned()),
            None => in_plan(&column.data_type).duckdb_type(),
        };
        let sent = on_wire(&column.data_type).unwrap_or_else(|| column.data_type.clone());
        let Some(told) = told else {
            return Arc::new(sent.duckdb_field(field.name(), field.is_nullable()));
        };
        Arc::new(Field::new(field.name(), sent.storage(), field.is_nullable()).with_metadata(HashMap::from([
            ("ARROW:extension:name".to_owned(), DUCKDB_TYPE.to_owned()),
            ("ARROW:extension:metadata".to_owned(), told),
        ])))
    });
    let schema = Schema::new(fields.collect::<Vec<_>>());
    let mut writer = StreamWriter::try_new(Vec::new(), &schema).expect("every type has an Arrow form");
    std::mem::take(writer.get_mut())
}

/// How a client is told a type in a field's metadata.
const DUCKDB_TYPE: &str = "n6k.duckdb_type";

/// `batch`, as a client sent it, with each column DuckDB labels with its type as the values it sent: those are of the
/// type `on_wire` gives it.
pub fn off_wire_batch(batch: &RecordBatch) -> Result<RecordBatch, String> {
    let schema = batch.schema();
    if !schema.fields().iter().any(|field| field.extension_type_name() == Some(DUCKDB_TYPE)) {
        return Ok(batch.clone());
    }
    let field = |field: &Arc<Field>| {
        if field.extension_type_name() != Some(DUCKDB_TYPE) {
            return Ok(Arc::clone(field));
        }
        let told = field.extension_type_metadata().and_then(of_duckdb_type);
        let sent = told
            .as_ref()
            .and_then(on_wire)
            .ok_or_else(|| format!("column {}: a type it does not know", field.name()))?;
        Ok(Arc::new(sent.field(field.name(), field.is_nullable())))
    };
    let fields = schema.fields().iter().map(field).collect::<Result<Vec<_>, String>>()?;
    RecordBatch::try_new(Arc::new(Schema::new(fields)), batch.columns().to_vec()).map_err(|e| e.to_string())
}

/// `batch` as it is sent to a client.
pub fn on_wire_batch(batch: &RecordBatch) -> Result<RecordBatch, String> {
    let schema = batch.schema();
    let changed = |of: &Type| on_wire(of).is_some() || of.has_duckdb_layout();
    if !schema.fields().iter().any(|field| Type::try_from(field.as_ref()).is_ok_and(|of| changed(&of))) {
        return Ok(batch.clone());
    }
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    for (field, values) in schema.fields().iter().zip(batch.columns()) {
        let of = Type::try_from(field.as_ref()).map_err(|e| e.to_string())?;
        if !changed(&of) {
            columns.push(Arc::clone(values));
            fields.push(Arc::clone(field));
            continue;
        }
        let wrong = |e: TypeError| format!("column {}: {e}", field.name());
        let (sent, values) = match on_wire(&of) {
            Some(sent) => (sent.clone(), sent.fit_from(&of, values).map_err(wrong)?),
            None => (of.clone(), of.fit_of(field, values).map_err(wrong)?),
        };
        columns.push(sent.to_duckdb(&values).map_err(wrong)?);
        fields.push(Arc::new(sent.duckdb_field(field.name(), field.is_nullable())));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(|e| e.to_string())
}

/// `value`, an array of one, as a client says it; `None` if it has no way to.
pub fn constant(of: &Type, value: &ArrayRef) -> Option<Json> {
    let value = of.fit(value).ok()?;
    in_plan(of).literal(&value).or_else(|| Some(cast(literal("string", of.write_constant(&value)?.into()), &said(of))))
}

pub fn cast(input: Json, to: &Json) -> Json {
    json!({ "cast": { "type": to, "input": input, "failureBehavior": "FAILURE_BEHAVIOR_THROW_EXCEPTION" } })
}

fn literal(kind: &str, value: Json) -> Json {
    json!({ "literal": { kind: value } })
}

/// What `node` is, if it is a type that DataFusion does not read as a client means it: one Substrait has none for, which
/// is given by name, or one in `UNREAD`.
pub fn unread(node: &Json) -> Option<Result<Type, TypeError>> {
    if let Some(name) = node.pointer("/userDefined/typeParameters/0/string") {
        return Some(name.as_str()?.parse());
    }
    UNREAD.iter().find_map(|unread| unread(node))
}

type Unread = fn(&Json) -> Option<Result<Type, TypeError>>;

const UNREAD: &[Unread] = &[time::unread, timestamp::unread, timestamp_tz::unread, uuid::unread, structure::unread];

/// `node`'s body if it is a `kind`.
fn body<'a>(node: &'a Json, kind: &str) -> Option<&'a Json> {
    node.get(kind).filter(|body| body.get("nullability").is_some())
}

type Honours = fn(&str, &str, &[String]) -> Option<bool>;

const OPTIONS: &[Honours] = &[json::honours];

/// Whether a call of `function` that says `option` is done as it asks; `None` if no type knows the option on it.
pub fn honours(option: &str, function: &str, preference: &[String]) -> Option<bool> {
    OPTIONS.iter().find_map(|honours| honours(option, function, preference))
}

/// One Substrait has, with what else it says of it.
fn substrait(kind: &str, mut body: Json) -> Json {
    body["nullability"] = "NULLABILITY_NULLABLE".into();
    json!({ kind: body })
}

/// One that is still given by name where DataFusion reads it: `readable` has no other way to say it.
pub fn of_named(named: &UserDefined) -> Option<Result<Type, TypeError>> {
    match named.type_parameters.first()?.parameter.as_ref()? {
        Parameter::String(name) => Some(name.parse()),
        _ => None,
    }
}

/// One Substrait has none for, by name.
pub fn named(name: &str) -> Json {
    substrait("userDefined", json!({ "typeReference": 0, "typeParameters": [{ "string": name }] }))
}
