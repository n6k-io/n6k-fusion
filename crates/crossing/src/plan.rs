//! The client's Substrait, as JSON: what it writes, and what DataFusion must see instead.

use base64::Engine;
use datafusion::arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use datafusion::common::NullEquality;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{Expr, Join, JoinType, LogicalPlan};
use datafusion::prelude::SessionContext;
use datafusion_substrait::logical_plan::consumer::from_substrait_extended_expr;
use serde_json::{Value as Json, json};

use crate::error::LinkError;

const SLICE_TYPE: &str = "type.googleapis.com/crossing.Slice";

/// Replace every crossing `Slice` wrapper by its input; refuse any other crossing extension.
pub fn unwrap_slices(node: Json) -> Result<Json, LinkError> {
    match node {
        Json::Object(mut map) => {
            if let Some(Json::Object(single)) = map.get("extensionSingle") {
                let kind = single.get("detail").and_then(|d| d.get("@type")).and_then(Json::as_str);
                if kind == Some(SLICE_TYPE) {
                    let Some(Json::Object(mut single)) = map.remove("extensionSingle") else {
                        unreachable!()
                    };
                    let input = single.remove("input").ok_or_else(|| LinkError::invalid_input("Slice has no input"))?;
                    return unwrap_slices(input);
                }
            }
            if let Some(kind) = map.get("@type").and_then(Json::as_str)
                && kind.contains("crossing.")
            {
                return Err(LinkError::not_implemented(format!("n6k-fusion does not serve {kind} yet")));
            }
            map.into_iter()
                .map(|(k, v)| unwrap_slices(v).map(|v| (k, v)))
                .collect::<Result<_, _>>()
                .map(Json::Object)
        }
        Json::Array(items) => items.into_iter().map(unwrap_slices).collect::<Result<_, _>>().map(Json::Array),
        other => Ok(other),
    }
}

/// Rewrites what DataFusion's plan reader refuses or misreads.
///
/// `time`, `timestamp` and `timestampTz`, deprecated and all in microseconds: it refuses the first and
/// last, and takes `timestamp` for seconds. An untyped null: it has no such type. Bytes, sent as their
/// text with `\xNN` escapes: it would keep the escapes. A list sent as its text: it would make a list
/// of that one text.
pub fn readable(node: &mut Json) -> Result<(), LinkError> {
    match node {
        Json::Object(map) => {
            for (old, new, variation) in [
                ("time", "precisionTime", 1),
                ("timestamp", "precisionTimestamp", 0),
                ("timestampTz", "precisionTimestampTz", 0),
            ] {
                if !map.get(old).is_some_and(|t| t.get("nullability").is_some()) {
                    continue;
                }
                let mut body = map.remove(old).expect("just found");
                body["precision"] = 6.into();
                body["typeVariationReference"] = variation.into();
                map.insert(new.to_owned(), body);
            }
            if map.get("null").and_then(|t| t.pointer("/userDefined/typeParameters/0/string")) == Some(&json!("\"NULL\"")) {
                map.insert("null".to_owned(), json!({ "string": { "nullability": "NULLABILITY_NULLABLE" } }));
            }
            if let Some(cast) = map.get("cast")
                && let Some(text) = cast.pointer("/input/literal/string").and_then(Json::as_str)
            {
                if cast.pointer("/type/list").is_some() {
                    return Err(LinkError::not_implemented("n6k-fusion does not serve list literals yet"));
                }
                if cast.pointer("/type/binary").is_some() {
                    let bytes = base64::engine::general_purpose::STANDARD.encode(unescaped(text)?);
                    map.remove("cast");
                    map.insert("literal".to_owned(), json!({ "binary": bytes }));
                }
            }
            map.values_mut().try_for_each(readable)
        }
        Json::Array(items) => items.iter_mut().try_for_each(readable),
        _ => Ok(()),
    }
}

/// The bytes a text with `\xNN` escapes stands for.
fn unescaped(text: &str) -> Result<Vec<u8>, LinkError> {
    let mut bytes = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let [first, after @ ..] = rest {
        if *first != b'\\' {
            bytes.push(*first);
            rest = after;
            continue;
        }
        let byte = after
            .strip_prefix(b"x")
            .and_then(|hex| hex.get(..2))
            .filter(|hex| hex.iter().all(u8::is_ascii_hexdigit))
            .and_then(|hex| u8::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok())
            .ok_or_else(|| LinkError::invalid_input("a backslash in bytes is not followed by xNN"))?;
        bytes.push(byte);
        rest = &after[3..];
    }
    Ok(bytes)
}

/// The client sends `x IN (…)` as a mark join on `=`, whose mark is NULL where SQL's `IN` is, and
/// `EXISTS` as one on `IS NOT DISTINCT FROM`. DataFusion's reader tells them apart only by how
/// they compare nulls, and marks neither null-aware.
pub fn null_aware_in(plan: LogicalPlan) -> Result<LogicalPlan, DataFusionError> {
    plan.transform_up_with_subqueries(|node| match node {
        LogicalPlan::Join(join)
            if join.join_type == JoinType::LeftMark
                && join.null_equality == NullEquality::NullEqualsNothing
                && !join.on.is_empty() =>
        {
            let null_aware_value_keys = join.on.len();
            let aware = Join { null_aware: true, null_aware_value_keys, ..join };
            Ok(Transformed::yes(LogicalPlan::Join(aware).recompute_schema()?))
        }
        other => Ok(Transformed::no(other)),
    })?
    .map_data(|plan| plan.transform_up(|node| node.recompute_schema().map(Transformed::yes)).map(|t| t.data))
    .map(|t| t.data)
}

#[derive(Clone, Copy, PartialEq)]
pub enum Verb {
    Insert,
    Update,
    Delete,
}

impl Verb {
    pub fn name(self) -> &'static str {
        match self {
            Verb::Insert => "insert",
            Verb::Update => "update",
            Verb::Delete => "delete",
        }
    }
}

pub struct WriteSpec {
    pub verb: Verb,
    /// `None` for the link's own.
    pub catalog: Option<String>,
    pub schema: String,
    pub table: String,
    pub target_columns: Vec<String>,
    pub set_columns: Vec<String>,
    /// UPDATE/DELETE: which rows, over `target_columns`; absent for every row.
    pub condition: Option<Json>,
    /// UPDATE: the new value of each of `set_columns`, over `target_columns`.
    pub values: Vec<Json>,
}

const WRITE_TYPE: &str = "type.googleapis.com/crossing.Write";
const SEAM_TYPE: &str = "type.googleapis.com/crossing.Seam";

/// The `Write` a statement performs: the relation the root's `Slice` wraps. An INSERT wraps the
/// client's rows (a `Seam`); an UPDATE or DELETE stands alone and names its rows by `condition`.
pub fn write_of(plan: &Json) -> Result<Option<WriteSpec>, LinkError> {
    let detail_type = |rel: &Json, kind: &str| -> Option<String> {
        rel.get(kind)?.get("detail")?.get("@type")?.as_str().map(str::to_owned)
    };
    let Some(sliced) = plan.pointer("/relations/0/root/input/extensionSingle/input") else {
        return Ok(None);
    };
    let (write, over_rows) = if detail_type(sliced, "extensionSingle").as_deref() == Some(WRITE_TYPE) {
        (&sliced["extensionSingle"], true)
    } else if detail_type(sliced, "extensionLeaf").as_deref() == Some(WRITE_TYPE) {
        (&sliced["extensionLeaf"], false)
    } else {
        return Ok(None);
    };
    let detail = &write["detail"];
    let refuse = |what: &str| Err(LinkError::not_implemented(format!("n6k-fusion does not serve {what} yet")));
    let verb = match detail["verb"].as_i64() {
        Some(1) => Verb::Insert,
        Some(2) => Verb::Update,
        Some(3) => Verb::Delete,
        _ => return refuse("MERGE or CREATE TABLE AS"),
    };
    if detail["merge"].as_bool() == Some(true) || detail["onConflict"].as_i64().unwrap_or(0) != 0 {
        return refuse("ON CONFLICT or MERGE");
    }
    let nonempty = |key: &str| detail[key].as_array().is_some_and(|a| !a.is_empty());
    if nonempty("returning") || nonempty("actions") {
        return refuse("RETURNING");
    }
    match verb {
        Verb::Insert if nonempty("values") => return refuse("DEFAULT VALUES"),
        Verb::Insert if !over_rows || detail_type(&write["input"], "extensionLeaf").as_deref() != Some(SEAM_TYPE) => {
            return refuse("an INSERT whose rows are not sent by the client");
        }
        Verb::Update | Verb::Delete if over_rows => return refuse("UPDATE … FROM or DELETE … USING"),
        _ => {}
    }
    let strings = |key: &str| -> Vec<String> {
        detail[key]
            .as_array()
            .map(|a| a.iter().filter_map(|v| v.as_str().map(str::to_owned)).collect())
            .unwrap_or_default()
    };
    Ok(Some(WriteSpec {
        verb,
        catalog: detail["catalog"].as_str().filter(|c| !c.is_empty()).map(str::to_owned),
        schema: detail["schema"].as_str().unwrap_or("main").to_owned(),
        table: detail["table"].as_str().unwrap_or_default().to_owned(),
        target_columns: strings("targetColumns"),
        set_columns: strings("setColumns"),
        condition: detail.get("condition").filter(|c| !c.is_null()).cloned(),
        values: detail["values"].as_array().cloned().unwrap_or_default(),
    }))
}

/// The catalogs of the tables a plan reads; `own` for a name without one.
pub fn catalogs_read<'a>(plan: &'a Json, own: &'a str) -> Vec<&'a str> {
    match plan {
        Json::Object(map) => {
            let mut catalogs: Vec<&str> = map.values().flat_map(|v| catalogs_read(v, own)).collect();
            if let Some(names) = map.get("namedTable").and_then(|t| t.get("names")).and_then(Json::as_array) {
                catalogs.push(if names.len() == 3 { names[0].as_str().unwrap_or(own) } else { own });
            }
            catalogs
        }
        Json::Array(items) => items.iter().flat_map(|v| catalogs_read(v, own)).collect(),
        _ => Vec::new(),
    }
}

/// The types of a write's `target_columns`.
fn types_of(write: &WriteSpec, schema: &SchemaRef) -> Result<Vec<Json>, LinkError> {
    let field = |c: &String| schema.field_with_name(c).map_err(|e| LinkError::invalid_input(e.to_string()));
    write.target_columns.iter().map(|c| substrait_type(field(c)?.data_type())).collect()
}

/// Substrait's spelling of an Arrow type, for the tables an UPDATE or DELETE reads.
fn substrait_type(data_type: &DataType) -> Result<Json, LinkError> {
    let kind = match data_type {
        DataType::Boolean => "bool",
        DataType::Int8 => "i8",
        DataType::Int16 => "i16",
        DataType::Int32 => "i32",
        DataType::Int64 => "i64",
        DataType::Float32 => "fp32",
        DataType::Float64 => "fp64",
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string",
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "binary",
        DataType::Date32 => "date",
        other => {
            let digits = |unit: &TimeUnit| match unit {
                TimeUnit::Second => 0,
                TimeUnit::Millisecond => 3,
                TimeUnit::Microsecond => 6,
                TimeUnit::Nanosecond => 9,
            };
            let (kind, mut body) = match other {
                DataType::Decimal128(precision, scale) => ("decimal", json!({ "precision": precision, "scale": scale })),
                DataType::Time64(unit) => {
                    ("precisionTime", json!({ "precision": digits(unit), "typeVariationReference": 1 }))
                }
                DataType::Timestamp(unit, None) => ("precisionTimestamp", json!({ "precision": digits(unit) })),
                DataType::Timestamp(unit, Some(_)) => ("precisionTimestampTz", json!({ "precision": digits(unit) })),
                DataType::List(item) => ("list", json!({ "type": substrait_type(item.data_type())? })),
                _ => {
                    return Err(LinkError::not_implemented(format!(
                        "n6k-fusion does not serve UPDATE or DELETE on {other} columns yet"
                    )));
                }
            };
            body["nullability"] = "NULLABILITY_NULLABLE".into();
            return Ok(json!({ kind: body }));
        }
    };
    Ok(json!({ kind: { "nullability": "NULLABILITY_NULLABLE" } }))
}

/// `expressions` over a write's `target_columns`, read with the client plan's function extensions.
pub async fn expressions_of_write(
    plan: &Json,
    write: &WriteSpec,
    schema: &SchemaRef,
    expressions: &[Json],
) -> Result<Vec<Expr>, LinkError> {
    if expressions.is_empty() {
        return Ok(Vec::new());
    }
    let types = types_of(write, schema)?;
    let mut extended = json!({
        "baseSchema": {
            "names": write.target_columns,
            "struct": { "types": types, "nullability": "NULLABILITY_REQUIRED" }
        },
        "referredExpr": expressions
            .iter()
            .enumerate()
            .map(|(i, e)| json!({ "expression": e, "outputNames": [format!("c{i}")] }))
            .collect::<Vec<_>>(),
    });
    for key in ["version", "extensionUris", "extensionUrns", "extensions"] {
        if let Some(value) = plan.get(key) {
            extended[key] = value.clone();
        }
    }
    let extended = serde_json::from_value(extended).map_err(|e| LinkError::invalid_input(format!("plan: {e}")))?;
    let read = from_substrait_extended_expr(&SessionContext::new().state(), &extended).await?;
    Ok(read.exprs.into_iter().map(|(expr, _)| expr).collect())
}

/// `SELECT target_columns..., values... FROM table WHERE condition` as a Substrait plan, keeping the
/// client plan's function extensions so `condition` and `values` resolve.
pub fn rows_of_write(plan: &Json, catalog: &str, write: &WriteSpec, schema: &SchemaRef) -> Result<Json, LinkError> {
    let types = types_of(write, schema)?;
    let mut rel = serde_json::json!({
        "read": {
            "baseSchema": {
                "names": write.target_columns,
                "struct": { "types": types, "nullability": "NULLABILITY_REQUIRED" }
            },
            "namedTable": { "names": [catalog, write.schema, write.table] }
        }
    });
    if let Some(condition) = &write.condition {
        rel = serde_json::json!({ "filter": { "input": rel, "condition": condition } });
    }
    if !write.values.is_empty() {
        rel = serde_json::json!({ "project": { "input": rel, "expressions": write.values } });
    }
    let mut names: Vec<String> = write.target_columns.clone();
    names.extend((0..write.values.len()).map(|i| format!("__n6k_value_{i}")));
    let mut synthetic = plan.clone();
    synthetic["relations"] = serde_json::json!([{ "root": { "input": rel, "names": names } }]);
    Ok(synthetic)
}

#[cfg(test)]
mod tests {
    use datafusion_substrait::substrait::proto::Plan;

    use super::*;

    #[test]
    fn bytes_from_text() {
        assert_eq!(unescaped("a\\x00\\xFf\\x5Cb").unwrap(), b"a\x00\xff\\b");
        for bad in ["\\", "\\x", "\\x0", "\\n", "\\x+1", "\\x0é"] {
            assert!(unescaped(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn unwraps_every_captured_read_plan() {
        for name in ["scan", "project_filter", "limit_sort", "agg", "join", "in_like_case", "window", "union", "near_join"] {
            let path = format!("{}/../../tests/fixtures/plans/{name}.json", env!("CARGO_MANIFEST_DIR"));
            let json: Json = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
            let unwrapped = unwrap_slices(json).unwrap();
            assert!(!unwrapped.to_string().contains("crossing."), "{name}");
            serde_json::from_value::<Plan>(unwrapped).unwrap_or_else(|e| panic!("{name}: {e}"));
        }
    }

    #[test]
    fn refuses_writes_and_ctes() {
        for name in ["insert", "update", "cte"] {
            let path = format!("{}/../../tests/fixtures/plans/{name}.json", env!("CARGO_MANIFEST_DIR"));
            let json: Json = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
            let error = unwrap_slices(json).unwrap_err();
            assert_eq!(error.exception_type, "Not implemented", "{name}");
        }
    }
}
