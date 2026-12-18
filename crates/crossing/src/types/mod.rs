//! A `Type` in a plan. Each has a file of its own, as in `n6k_fusion_core::types`.

mod binary;
mod boolean;
mod date;
mod decimal;
mod duration;
mod float;
mod int;
mod interval;
mod json;
mod list;
mod null;
mod structure;
mod text;
mod time;
mod timestamp;
mod timestamp_tz;
mod uuid;

use datafusion::arrow::array::{ArrayRef, RecordBatch};
use datafusion_substrait::substrait::proto::r#type::{UserDefined, parameter::Parameter};
use serde_json::{Value as Json, json};

use n6k_fusion_core::types::{Type, TypeError};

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
        Type::Float(float) => float,
        Type::Decimal(size) => size,
        Type::Text => &text::Text,
        Type::Binary => &binary::Binary,
        Type::Date => &date::Date,
        Type::Time => &time::Time,
        Type::Timestamp(unit) => unit,
        Type::TimestampTz => &timestamp_tz::TimestampTz,
        Type::Duration(duration) => duration,
        Type::Interval => &interval::Interval,
        Type::Uuid => &uuid::Uuid,
        Type::Json => &json::JsonText,
        Type::List(item) => item,
        Type::Struct(fields) => fields,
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

type Honours = fn(&str, &[String]) -> Option<bool>;

const OPTIONS: &[Honours] = &[json::honours];

/// Whether a call that says `option` is done as it asks; `None` if no type knows the option.
pub fn honours(option: &str, preference: &[String]) -> Option<bool> {
    OPTIONS.iter().find_map(|honours| honours(option, preference))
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
