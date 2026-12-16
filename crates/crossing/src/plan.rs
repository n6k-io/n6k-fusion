//! The client's Substrait, as JSON: what it writes, and what DataFusion must see instead.

use std::collections::HashSet;
use std::sync::Arc;

use base64::Engine;
use datafusion::arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, NullEquality};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{Expr, Join, JoinType, LogicalPlan};
use datafusion::prelude::SessionContext;
use datafusion_substrait::extensions::Extensions;
use datafusion_substrait::logical_plan::consumer::{
    DefaultSubstraitConsumer, from_substrait_extended_expr, from_substrait_named_struct,
};
use datafusion_substrait::substrait::proto::NamedStruct;
use serde_json::{Value as Json, json};

use crate::error::LinkError;
use crate::security::check_calls;
use crate::session::SEAMS;
use n6k_fusion_core::database::Database;
use n6k_fusion_core::write::{Action, Matched, ROW_ID, SOURCE, TARGET, Then, When};

const SLICE_TYPE: &str = "type.googleapis.com/crossing.Slice";

/// Replace every crossing `Slice` wrapper by its input; refuse any other crossing extension.
pub fn unwrap_slices(node: Json) -> Result<Json, LinkError> {
    match node {
        Json::Object(mut map) => {
            if let Some(Json::Object(single)) = map.get("extensionSingle") {
                let kind = single.get("detail").and_then(|d| d.get("@type")).and_then(Json::as_str);
                if kind == Some(SLICE_TYPE) {
                    let Some(Json::Object(mut single)) = map.remove("extensionSingle") else { unreachable!() };
                    let input = single.remove("input").ok_or_else(|| LinkError::invalid_input("Slice has no input"))?;
                    return unwrap_slices(input);
                }
            }
            if let Some(kind) = map.get("@type").and_then(Json::as_str)
                && kind.contains("crossing.")
            {
                return Err(LinkError::not_implemented(format!("n6k-fusion does not serve {kind} yet")));
            }
            map.into_iter().map(|(k, v)| unwrap_slices(v).map(|v| (k, v))).collect::<Result<_, _>>().map(Json::Object)
        }
        Json::Array(items) => items.into_iter().map(unwrap_slices).collect::<Result<_, _>>().map(Json::Array),
        other => Ok(other),
    }
}

/// Spells every key as the client does: the plan reader takes `named_table` for `namedTable`, and what checks a plan
/// looks for the second.
pub fn camel_cased(node: Json) -> Result<Json, LinkError> {
    Ok(match node {
        Json::Object(map) => {
            let mut renamed = serde_json::Map::new();
            for (key, value) in map {
                let mut parts = key.split('_');
                let mut camel = parts.next().unwrap_or_default().to_owned();
                for part in parts {
                    let mut letters = part.chars();
                    camel.extend(letters.next().map(|c| c.to_ascii_uppercase()));
                    camel.push_str(letters.as_str());
                }
                if renamed.insert(camel, camel_cased(value)?).is_some() {
                    return Err(LinkError::invalid_input(format!("the plan spells {key:?} in two ways")));
                }
            }
            Json::Object(renamed)
        }
        Json::Array(items) => Json::Array(items.into_iter().map(camel_cased).collect::<Result<_, _>>()?),
        other => other,
    })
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
            if map.get("null").and_then(|t| t.pointer("/userDefined/typeParameters/0/string"))
                == Some(&json!("\"NULL\""))
            {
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

const WRITE_TYPE: &str = "type.googleapis.com/crossing.Write";
const SEAM_TYPE: &str = "type.googleapis.com/crossing.Seam";
const CTE_TYPE: &str = "type.googleapis.com/crossing.MaterializedCte";
const CTE_REF_TYPE: &str = "type.googleapis.com/crossing.CteRef";
const DISTINCT_ON_TYPE: &str = "type.googleapis.com/crossing.DistinctOn";

/// How large a plan may become once its CTEs stand where they are read: one that reads another twice, and so on,
/// doubles with each.
const MOST_NODES: usize = 1_000_000;
/// And how deep, as serde_json allows a plan's text: more could overflow the stack, which kills the process.
const DEEPEST: usize = 128;

fn invalid(message: &str) -> LinkError {
    LinkError::invalid_input(message)
}

fn extension<'a>(relation: &'a Json, kind: &str, detail_type: &str) -> Option<&'a Json> {
    let extension = relation.get(kind)?;
    (extension.pointer("/detail/@type")?.as_str()? == detail_type).then_some(extension)
}

/// Puts what DataFusion has a relation for in place of crossing's own: a CTE where it is read, and `DISTINCT ON` as
/// the first row of each window.
pub fn expanded(plan: &mut Json) -> Result<(), LinkError> {
    let mut functions = Functions::default();
    let mut left = MOST_NODES;
    if let Some(relations) = plan.get_mut("relations") {
        expand(relations, &mut Vec::new(), &mut functions, &mut left)?;
        if depth(relations) > DEEPEST {
            return Err(invalid("the plan is too deep"));
        }
    }
    functions.declare(plan);
    Ok(())
}

fn nodes(node: &Json) -> usize {
    1 + match node {
        Json::Object(map) => map.values().map(nodes).sum(),
        Json::Array(items) => items.iter().map(nodes).sum(),
        _ => 0,
    }
}

fn depth(node: &Json) -> usize {
    1 + match node {
        Json::Object(map) => map.values().map(depth).max().unwrap_or(0),
        Json::Array(items) => items.iter().map(depth).max().unwrap_or(0),
        _ => 0,
    }
}

fn expand(
    node: &mut Json,
    ctes: &mut Vec<(u64, Json)>,
    functions: &mut Functions,
    left: &mut usize,
) -> Result<(), LinkError> {
    if let Some(cte) = extension(node, "extensionMulti", CTE_TYPE) {
        let number = cte["detail"]["cte"].as_u64().ok_or_else(|| invalid("a CTE has no number"))?;
        let Some([definition, body]) = cte["inputs"].as_array().map(Vec::as_slice) else {
            return Err(invalid("a CTE has a definition and a body"));
        };
        let (mut definition, mut body) = (definition.clone(), body.clone());
        expand(&mut definition, ctes, functions, left)?;
        ctes.push((number, definition));
        expand(&mut body, ctes, functions, left)?;
        ctes.pop();
        *node = body;
        return Ok(());
    }
    if let Some(reference) = extension(node, "extensionLeaf", CTE_REF_TYPE) {
        let number = reference["detail"]["cte"].as_u64();
        let definition = ctes.iter().rev().find(|(n, _)| Some(*n) == number);
        let (_, definition) = definition.ok_or_else(|| invalid("a CTE is read outside its body"))?;
        *left = left.checked_sub(nodes(definition)).ok_or_else(|| invalid("the plan is too large"))?;
        *node = definition.clone();
        return Ok(());
    }
    if extension(node, "extensionSingle", DISTINCT_ON_TYPE).is_some() {
        let mut distinct = node["extensionSingle"].take();
        let mut input = distinct["input"].take();
        expand(&mut input, ctes, functions, left)?;
        *node = first_of_each(input, &distinct["detail"], functions)?;
        return Ok(());
    }
    match node {
        Json::Object(map) => map.values_mut().try_for_each(|v| expand(v, ctes, functions, left)),
        Json::Array(items) => items.iter_mut().try_for_each(|v| expand(v, ctes, functions, left)),
        _ => Ok(()),
    }
}

/// Functions a rewrite calls, declared once the plan's own anchors are known. Until then their references are
/// negative.
#[derive(Default)]
struct Functions(Vec<&'static str>);

impl Functions {
    fn reference(&mut self, name: &'static str) -> i64 {
        if !self.0.contains(&name) {
            self.0.push(name);
        }
        -1 - self.0.iter().position(|n| *n == name).expect("just added") as i64
    }

    fn declare(&self, plan: &mut Json) {
        if self.0.is_empty() {
            return;
        }
        let anchors = plan["extensions"].as_array().into_iter().flatten();
        let last = anchors.filter_map(|e| e.pointer("/extensionFunction/functionAnchor")?.as_u64()).max();
        let first = last.unwrap_or(0) + 1;
        fn settle(node: &mut Json, first: u64) {
            match node {
                Json::Object(map) => {
                    for (key, value) in map {
                        match value.as_i64() {
                            Some(n) if n < 0 && key == "functionReference" => *value = (first + (-1 - n) as u64).into(),
                            _ => settle(value, first),
                        }
                    }
                }
                Json::Array(items) => items.iter_mut().for_each(|item| settle(item, first)),
                _ => {}
            }
        }
        settle(&mut plan["relations"], first);
        if !plan["extensions"].is_array() {
            plan["extensions"] = json!([]);
        }
        let declared = plan["extensions"].as_array_mut().expect("just made one");
        for (i, name) in self.0.iter().enumerate() {
            declared.push(json!({ "extensionFunction": { "functionAnchor": first + i as u64, "name": name } }));
        }
    }
}

fn first_of_each(input: Json, detail: &Json, functions: &mut Functions) -> Result<Json, LinkError> {
    let width =
        width(&input).ok_or_else(|| LinkError::not_implemented("n6k-fusion does not serve this DISTINCT ON yet"))?;
    let i64_type = json!({ "i64": { "nullability": "NULLABILITY_NULLABLE" } });
    let number = json!({ "windowFunction": {
        "functionReference": functions.reference("row_number"),
        "arguments": [],
        "partitions": detail["targets"],
        "sorts": detail.get("sorts").cloned().unwrap_or_else(|| json!([])),
        "boundsType": "BOUNDS_TYPE_RANGE",
        "lowerBound": { "unbounded": {} },
        "upperBound": { "currentRow": {} },
        "outputType": i64_type,
        "invocation": "AGGREGATION_INVOCATION_ALL",
    }});
    let field = |i: usize| json!({ "selection": { "directReference": { "structField": { "field": i } }, "rootReference": {} } });
    let first = json!({ "scalarFunction": {
        "functionReference": functions.reference("equal"),
        "outputType": { "bool": { "nullability": "NULLABILITY_NULLABLE" } },
        "arguments": [{ "value": field(width) }, { "value": { "literal": { "i64": "1" } } }],
    }});
    let emit = |from: usize| json!({ "emit": { "outputMapping": (from..from + width).collect::<Vec<_>>() } });
    Ok(json!({ "project": {
        "common": emit(width + 1),
        "input": { "filter": { "input": { "project": { "input": input, "expressions": [number] } }, "condition": first } },
        "expressions": (0..width).map(field).collect::<Vec<_>>(),
    }}))
}

/// How many columns a relation has; `None` for the kinds this does not know.
fn width(relation: &Json) -> Option<usize> {
    let (kind, body) = relation.as_object()?.iter().next()?;
    if let Some(emitted) = body.pointer("/common/emit/outputMapping") {
        return Some(emitted.as_array()?.len());
    }
    match kind.as_str() {
        "project" => Some(width(&body["input"])? + body["expressions"].as_array()?.len()),
        "filter" | "sort" | "fetch" => width(&body["input"]),
        "cross" => Some(width(&body["left"])? + width(&body["right"])?),
        "set" => width(&body["inputs"][0]),
        "read" => match body.pointer("/projection/select/structItems") {
            Some(items) => Some(items.as_array()?.len()),
            None => Some(body.pointer("/baseSchema/names")?.as_array()?.len()),
        },
        _ => None,
    }
}

/// A read that projects the place after its table's last column is of its `ROW_ID`, which its schema leaves out.
pub fn named_row_ids(node: &mut Json) {
    match node {
        Json::Object(map) => {
            if let Some(read) = map.get_mut("read") {
                let columns = read.pointer("/baseSchema/names").and_then(Json::as_array).map_or(0, Vec::len);
                let items = read.pointer("/projection/select/structItems").and_then(Json::as_array);
                let past = |item: &Json| item["field"].as_u64() == Some(columns as u64);
                if items.is_some_and(|items| items.iter().any(past)) {
                    let names = read.pointer_mut("/baseSchema/names").and_then(Json::as_array_mut);
                    names.into_iter().for_each(|names| names.push(ROW_ID.into()));
                    let types = read.pointer_mut("/baseSchema/struct/types").and_then(Json::as_array_mut);
                    let row_id = json!({ "i64": { "nullability": "NULLABILITY_NULLABLE" } });
                    types.into_iter().for_each(|types| types.push(row_id.clone()));
                }
            }
            map.values_mut().for_each(named_row_ids);
        }
        Json::Array(items) => items.iter_mut().for_each(named_row_ids),
        _ => {}
    }
}

/// One of a statement's slices: what runs here as a pipeline, its rows the client's.
pub struct Slice {
    pub id: i64,
    /// A whole plan of one relation, with the statement's function extensions.
    pub plan: Json,
    /// Those whose rows the client sends, and their columns.
    pub seams: Vec<(i64, SchemaRef)>,
}

pub fn slices(plan: &Json) -> Result<Vec<Slice>, LinkError> {
    let relations = plan["relations"].as_array().ok_or_else(|| invalid("a plan has no relations"))?;
    relations
        .iter()
        .map(|relation| {
            let slice = extension(&relation["root"]["input"], "extensionSingle", SLICE_TYPE);
            let slice = slice.ok_or_else(|| invalid("a plan's relation is not a Slice"))?;
            let id = slice["detail"]["id"].as_i64().unwrap_or(0);
            let mut own = relation.clone();
            own["root"]["input"] = slice["input"].clone();
            let mut seams = Vec::new();
            read_seams(&mut own, &mut seams)?;
            let mut plan = plan.clone();
            plan["relations"] = json!([own]);
            Ok(Slice { id, plan, seams })
        })
        .collect()
}

/// Makes each seam a read of the table its rows will be in.
fn read_seams(node: &mut Json, seams: &mut Vec<(i64, SchemaRef)>) -> Result<(), LinkError> {
    if let Some(seam) = extension(node, "extensionLeaf", SEAM_TYPE) {
        let detail = &seam["detail"];
        let id = detail["id"].as_i64().unwrap_or(0);
        let types = detail["types"].as_array().ok_or_else(|| invalid("a Seam has no types"))?;
        let names: Vec<String> = (0..types.len()).map(|i| format!("c{i}")).collect();
        let schema = json!({ "names": names, "struct": { "types": types, "nullability": "NULLABILITY_REQUIRED" } });
        let read: NamedStruct =
            serde_json::from_value(schema.clone()).map_err(|e| LinkError::invalid_input(format!("a Seam: {e}")))?;
        let state = SessionContext::new().state();
        let extensions = Extensions::default();
        let consumer = DefaultSubstraitConsumer::new(&extensions, &state);
        let fields = from_substrait_named_struct(&consumer, &read)?;
        seams.push((id, Arc::new(fields.as_arrow().clone())));
        *node = json!({ "read": {
            "baseSchema": schema,
            "namedTable": { "names": [SEAMS.0, SEAMS.1, id.to_string()] },
        }});
        return Ok(());
    }
    match node {
        Json::Object(map) => map.values_mut().try_for_each(|v| read_seams(v, seams)),
        Json::Array(items) => items.iter_mut().try_for_each(|v| read_seams(v, seams)),
        _ => Ok(()),
    }
}

/// A write, as the client's plan says it. Its expressions are over the columns of its table, then its source's.
pub struct WriteSpec {
    /// `None` for the link's own.
    pub catalog: Option<String>,
    pub schema: String,
    pub table: String,
    pub target_columns: Vec<String>,
    /// A plan of its rows: the statement's, with this for its one relation.
    pub source: Option<Json>,
    detail: Json,
}

/// The write a slice is, if it is one.
pub fn write_of(plan: &Json) -> Result<Option<WriteSpec>, LinkError> {
    let root = &plan["relations"][0]["root"]["input"];
    let write = extension(root, "extensionSingle", WRITE_TYPE).or_else(|| extension(root, "extensionLeaf", WRITE_TYPE));
    let Some(write) = write else {
        return Ok(None);
    };
    let detail = &write["detail"];
    let source = write.get("input").map(|input| {
        let width = detail["sourceWidth"].as_u64().unwrap_or(0);
        let names: Vec<String> = (0..width).map(|i| format!("c{i}")).collect();
        let mut source = plan.clone();
        source["relations"] = json!([{ "root": { "input": input, "names": names } }]);
        source
    });
    Ok(Some(WriteSpec {
        catalog: detail["catalog"].as_str().filter(|c| !c.is_empty()).map(str::to_owned),
        schema: detail["schema"].as_str().unwrap_or("main").to_owned(),
        table: detail["table"].as_str().unwrap_or_default().to_owned(),
        target_columns: texts(&detail["targetColumns"]),
        source,
        detail: detail.clone(),
    }))
}

fn texts(node: &Json) -> Vec<String> {
    node.as_array().into_iter().flatten().filter_map(|v| v.as_str().map(str::to_owned)).collect()
}

impl WriteSpec {
    pub fn same_table(&self, other: &Self) -> bool {
        (&self.catalog, &self.schema, &self.table) == (&other.catalog, &other.schema, &other.table)
    }

    pub fn returning(&self) -> bool {
        self.detail["returning"].as_array().is_some_and(|r| !r.is_empty())
    }

    /// What it does, and to which rows. `target` and `source` are the columns its expressions name.
    pub async fn action(
        &self,
        plan: &Json,
        target: &SchemaRef,
        source: Option<&SchemaRef>,
        database: &dyn Database,
    ) -> Result<(Action, Option<Expr>), LinkError> {
        let refuse = |what: &str| Err(LinkError::not_implemented(format!("n6k-fusion does not serve {what}")));
        let scope = Scope::new(plan, &self.target_columns, target, source, database)?;
        let detail = &self.detail;
        let condition = scope.maybe(detail.get("condition")).await?;
        if detail["merge"].as_bool() == Some(true) {
            let mut whens = Vec::new();
            for action in detail["actions"].as_array().into_iter().flatten() {
                let matched = match action["when"].as_str() {
                    Some("WHEN_MATCHED") => Matched::Both,
                    Some("WHEN_NOT_MATCHED_BY_TARGET") => Matched::SourceOnly,
                    Some("WHEN_NOT_MATCHED_BY_SOURCE") => Matched::TargetOnly,
                    other => return Err(invalid(&format!("a MERGE clause for {other:?}"))),
                };
                let then = match action["type"].as_str() {
                    Some("MERGE_UPDATE") if matched != Matched::SourceOnly => Then::Update(scope.set(action).await?),
                    Some("MERGE_DELETE") if matched != Matched::SourceOnly => Then::Delete,
                    Some("MERGE_INSERT") if matched == Matched::SourceOnly => Then::Insert(scope.set(action).await?),
                    Some("MERGE_DO_NOTHING") => Then::Nothing,
                    other => return refuse(&format!("a MERGE clause that does {other:?}")),
                };
                whens.push(When { matched, condition: scope.maybe(action.get("condition")).await?, then });
            }
            return Ok((Action::Merge(whens), condition));
        }
        if detail["onConflict"].as_i64().unwrap_or(0) != 0 {
            return refuse("this ON CONFLICT");
        }
        let columns = texts(&detail["setColumns"]);
        Ok(match detail["verb"].as_i64() {
            Some(1) => {
                let width = source.map_or(0, |s| s.fields().len());
                let distinct: HashSet<&String> = columns.iter().collect();
                if distinct.len() != columns.len() || width != columns.len() {
                    return Err(invalid("an INSERT names each column it sets once"));
                }
                if let Some(unknown) = columns.iter().find(|c| target.field_with_name(c).is_err()) {
                    return Err(invalid(&format!("an INSERT sets {unknown:?}, which is not a column")));
                }
                (Action::Insert(columns), None)
            }
            Some(2) => {
                let set = scope.assignments(columns, &detail["values"]).await?;
                if set.is_empty() {
                    return Err(invalid("an UPDATE sets no column"));
                }
                (Action::Update(set), condition)
            }
            Some(3) => (Action::Delete, condition),
            _ => return refuse("CREATE TABLE AS"),
        })
    }
}

/// Reads a write's expressions, with the client plan's function extensions.
struct Scope<'a> {
    /// An extended expression, but for what it evaluates.
    base: Json,
    columns: Vec<Column>,
    /// The link's, which the client asks which functions there are.
    database: &'a dyn Database,
}

impl<'a> Scope<'a> {
    fn new(
        plan: &Json,
        target_columns: &[String],
        target: &SchemaRef,
        source: Option<&SchemaRef>,
        database: &'a dyn Database,
    ) -> Result<Self, LinkError> {
        let field = |c: &String| target.field_with_name(c).map_err(|e| LinkError::invalid_input(e.to_string()));
        let mut types =
            target_columns.iter().map(|c| substrait_type(field(c)?.data_type())).collect::<Result<Vec<_>, _>>()?;
        let mut columns: Vec<Column> = target_columns.iter().map(|c| Column::new(Some(TARGET), c)).collect();
        for (i, field) in source.iter().flat_map(|s| s.fields()).enumerate() {
            types.push(substrait_type(field.data_type())?);
            columns.push(Column::new(Some(SOURCE), format!("c{i}")));
        }
        // By place: a column of the table's may be named as one of the source's.
        let names: Vec<String> = (0..columns.len()).map(|i| format!("f{i}")).collect();
        let mut base = json!({
            "baseSchema": { "names": names, "struct": { "types": types, "nullability": "NULLABILITY_REQUIRED" } },
        });
        for key in ["version", "extensionUris", "extensionUrns", "extensions"] {
            if let Some(value) = plan.get(key) {
                base[key] = value.clone();
            }
        }
        Ok(Self { base, columns, database })
    }

    async fn all(&self, expressions: &[Json]) -> Result<Vec<Expr>, LinkError> {
        if expressions.is_empty() {
            return Ok(Vec::new());
        }
        let mut extended = self.base.clone();
        let named = expressions.iter().enumerate();
        extended["referredExpr"] =
            named.map(|(i, e)| json!({ "expression": e, "outputNames": [format!("c{i}")] })).collect();
        let extended = serde_json::from_value(extended).map_err(|e| LinkError::invalid_input(format!("plan: {e}")))?;
        let read = from_substrait_extended_expr(&SessionContext::new().state(), &extended).await?;
        for (expr, _) in &read.exprs {
            check_calls(expr, &read.input_schema, self.database)?;
        }
        read.exprs
            .into_iter()
            .map(|(expr, _)| {
                let placed = expr.transform(|e| match &e {
                    Expr::Column(c) => {
                        let place = c.name.strip_prefix('f').and_then(|i| i.parse::<usize>().ok());
                        let column = place.and_then(|i| self.columns.get(i));
                        let column = column.ok_or_else(|| DataFusionError::Plan(format!("no column {c}")))?;
                        Ok(Transformed::yes(Expr::Column(column.clone())))
                    }
                    _ => Ok(Transformed::no(e)),
                });
                Ok(placed?.data.unalias())
            })
            .collect()
    }

    async fn maybe(&self, expression: Option<&Json>) -> Result<Option<Expr>, LinkError> {
        match expression.filter(|e| !e.is_null()) {
            Some(expression) => Ok(self.all(std::slice::from_ref(expression)).await?.pop()),
            None => Ok(None),
        }
    }

    async fn assignments(&self, columns: Vec<String>, values: &Json) -> Result<Vec<(String, Expr)>, LinkError> {
        let values = self.all(values.as_array().map(Vec::as_slice).unwrap_or_default()).await?;
        if values.len() != columns.len() {
            return Err(invalid("a write gives each column it sets one value"));
        }
        Ok(columns.into_iter().zip(values).collect())
    }

    async fn set(&self, action: &Json) -> Result<Vec<(String, Expr)>, LinkError> {
        self.assignments(texts(&action["columns"]), &action["values"]).await
    }
}

/// What a plan says it writes, for the log.
pub struct Written<'a> {
    pub catalog: Option<&'a str>,
    pub schema: &'a str,
    pub table: &'a str,
    pub verb: &'static str,
}

pub fn writes(plan: &Json) -> Vec<Written<'_>> {
    let relations = plan["relations"].as_array().into_iter().flatten();
    relations
        .filter_map(|relation| {
            let write = &relation["root"]["input"]["extensionSingle"]["input"];
            let write = extension(write, "extensionSingle", WRITE_TYPE)
                .or_else(|| extension(write, "extensionLeaf", WRITE_TYPE))?;
            let detail = &write["detail"];
            let verb = match (detail["merge"].as_bool(), detail["verb"].as_i64()) {
                (Some(true), _) => "merge",
                (_, Some(1)) => "insert",
                (_, Some(2)) => "update",
                (_, Some(3)) => "delete",
                _ => "create",
            };
            Some(Written {
                catalog: detail["catalog"].as_str().filter(|c| !c.is_empty()),
                schema: detail["schema"].as_str().unwrap_or("main"),
                table: detail["table"].as_str().unwrap_or_default(),
                verb,
            })
        })
        .collect()
}

/// The `(catalog, schema, table)` of each table a plan reads, as it names them.
pub fn tables_read(plan: &Json) -> Vec<(Option<&str>, &str, &str)> {
    match plan {
        Json::Object(map) => {
            let mut tables: Vec<_> = map.values().flat_map(tables_read).collect();
            if let Some(names) = map.get("namedTable").and_then(|t| t.get("names")).and_then(Json::as_array) {
                let names: Vec<&str> = names.iter().filter_map(Json::as_str).collect();
                match names[..] {
                    [catalog, schema, table] => tables.push((Some(catalog), schema, table)),
                    [schema, table] => tables.push((None, schema, table)),
                    _ => {}
                }
            }
            tables
        }
        Json::Array(items) => items.iter().flat_map(tables_read).collect(),
        _ => Vec::new(),
    }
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

/// Substrait's spelling of an Arrow type, for what a write's expressions read.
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
                DataType::Decimal128(precision, scale) => {
                    ("decimal", json!({ "precision": precision, "scale": scale }))
                }
                DataType::Time64(unit) => {
                    ("precisionTime", json!({ "precision": digits(unit), "typeVariationReference": 1 }))
                }
                DataType::Timestamp(unit, None) => ("precisionTimestamp", json!({ "precision": digits(unit) })),
                DataType::Timestamp(unit, Some(_)) => ("precisionTimestampTz", json!({ "precision": digits(unit) })),
                DataType::List(item) => ("list", json!({ "type": substrait_type(item.data_type())? })),
                _ => {
                    return Err(LinkError::not_implemented(format!(
                        "n6k-fusion does not serve this write on {other} columns yet"
                    )));
                }
            };
            body["nullability"] = "NULLABILITY_NULLABLE".into();
            return Ok(json!({ kind: body }));
        }
    };
    Ok(json!({ kind: { "nullability": "NULLABILITY_NULLABLE" } }))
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
    fn keys_are_camel_cased() {
        let plan = json!({ "named_table": { "names": ["a_b"] }, "@type": "x_y", "baseSchema": [{ "type_variation_reference": 1 }] });
        let spelled = json!({ "namedTable": { "names": ["a_b"] }, "@type": "x_y", "baseSchema": [{ "typeVariationReference": 1 }] });
        assert_eq!(camel_cased(plan).unwrap(), spelled);
        let twice = json!({ "read": { "named_table": {}, "namedTable": {} } });
        assert!(camel_cased(twice).unwrap_err().message.contains("two ways"));
    }

    #[test]
    fn unwraps_every_captured_read_plan() {
        for name in
            ["scan", "project_filter", "limit_sort", "agg", "join", "in_like_case", "window", "union", "near_join"]
        {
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
