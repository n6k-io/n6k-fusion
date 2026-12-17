//! A `Type` in a plan.

use datafusion::arrow::datatypes::TimeUnit;
use serde_json::{Value as Json, json};

use n6k_fusion_core::types::{Float, Int, Type, TypeError};

/// What `node` is, if it is a type that DataFusion does not read as a client means it: one Substrait has none for, which
/// is given by name, or a `time`, `timestamp` or `timestampTz`, deprecated and all in microseconds, of which it refuses
/// the first and last and takes `timestamp` for seconds.
pub fn unread(node: &Json) -> Option<Result<Type, TypeError>> {
    if let Some(name) = node.pointer("/userDefined/typeParameters/0/string") {
        return Some(name.as_str()?.parse());
    }
    let is = |kind: &str| node.get(kind).is_some_and(|body| body.get("nullability").is_some());
    if is("time") {
        Some(Ok(Type::Time))
    } else if is("timestamp") {
        Some(Ok(Type::Timestamp(TimeUnit::Microsecond)))
    } else if is("timestampTz") {
        Some(Ok(Type::TimestampTz))
    } else if is("struct") && node.get("names").is_none() {
        // DataFusion's error is of its fields' names. With names, it is a table's columns.
        Some(Err(TypeError::Unsupported("STRUCT".to_owned())))
    } else {
        None
    }
}

/// One Substrait has none for, by name.
pub fn named(name: &str) -> Json {
    json!({ "userDefined": {
        "nullability": "NULLABILITY_NULLABLE", "typeReference": 0, "typeParameters": [{ "string": name }]
    } })
}

/// As a client says it.
pub fn said(of: &Type) -> Json {
    let kind = match of {
        Type::Int(Int::U8 | Int::U16 | Int::U32 | Int::U64)
        | Type::Timestamp(TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Nanosecond) => {
            return named(&of.to_string());
        }
        Type::List(item) => return json!({ "list": { "nullability": "NULLABILITY_NULLABLE", "type": said(item) } }),
        Type::Time => "time",
        Type::Timestamp(TimeUnit::Microsecond) => "timestamp",
        Type::TimestampTz => "timestampTz",
        Type::Boolean
        | Type::Int(Int::I8 | Int::I16 | Int::I32 | Int::I64)
        | Type::Float(_)
        | Type::Decimal(_)
        | Type::Text
        | Type::Binary
        | Type::Date => return readable(of),
    };
    json!({ kind: { "nullability": "NULLABILITY_NULLABLE" } })
}

/// As DataFusion's reader takes it.
pub fn readable(of: &Type) -> Json {
    let (kind, mut body) = match of {
        Type::Boolean => ("bool", json!({})),
        Type::Int(Int::I8) => ("i8", json!({})),
        Type::Int(Int::I16) => ("i16", json!({})),
        Type::Int(Int::I32) => ("i32", json!({})),
        Type::Int(Int::I64) => ("i64", json!({})),
        Type::Int(Int::U8) => ("i8", json!({ "typeVariationReference": 1 })),
        Type::Int(Int::U16) => ("i16", json!({ "typeVariationReference": 1 })),
        Type::Int(Int::U32) => ("i32", json!({ "typeVariationReference": 1 })),
        Type::Int(Int::U64) => ("i64", json!({ "typeVariationReference": 1 })),
        Type::Float(Float::F32) => ("fp32", json!({})),
        Type::Float(Float::F64) => ("fp64", json!({})),
        Type::Decimal(of) => ("decimal", json!({ "precision": of.precision(), "scale": of.scale() })),
        Type::Text => ("string", json!({})),
        Type::Binary => ("binary", json!({})),
        Type::Date => ("date", json!({})),
        Type::Time => ("precisionTime", json!({ "precision": 6, "typeVariationReference": 1 })),
        Type::Timestamp(unit) => {
            let precision = match unit {
                TimeUnit::Second => 0,
                TimeUnit::Millisecond => 3,
                TimeUnit::Microsecond => 6,
                TimeUnit::Nanosecond => 9,
            };
            ("precisionTimestamp", json!({ "precision": precision }))
        }
        Type::TimestampTz => ("precisionTimestampTz", json!({ "precision": 6 })),
        Type::List(item) => ("list", json!({ "type": readable(item) })),
    };
    body["nullability"] = "NULLABILITY_NULLABLE".into();
    json!({ kind: body })
}
