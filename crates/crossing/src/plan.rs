//! The client's plan: Substrait, as JSON, with crossing's own extensions. It is made into types here, once.

use std::collections::{HashMap, HashSet};

use base64::Engine;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DFSchema, TableReference};
use datafusion::logical_expr::Expr;
use datafusion_substrait::extensions::Extensions;
use datafusion_substrait::substrait::proto::rel::RelType;
use datafusion_substrait::substrait::proto::{self, Expression, PlanRel, Rel, RelRoot, SortField, Type, plan_rel};
use serde::{Deserialize, Deserializer};
use serde_json::{Value as Json, json};

use crate::error::LinkError;
use crate::reader::Reader;
use n6k_fusion_core::write::{Action, Matched, SOURCE, TARGET, Then, When};

const CROSSING: &str = "type.googleapis.com/crossing.";

fn invalid(message: &str) -> LinkError {
    LinkError::invalid_input(message)
}

fn not_a_plan(error: impl std::fmt::Display) -> LinkError {
    LinkError::invalid_input(format!("plan: {error}"))
}

/// What one of crossing's own relations says of itself.
pub enum Detail {
    Slice(SliceDetail),
    Seam(SeamDetail),
    Write(Box<Write>),
    MaterializedCte(CteDetail),
    CteRef(CteDetail),
    DistinctOn(DistinctDetail),
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub struct SliceDetail {
    id: i64,
}

/// Rows the client sends.
#[derive(Default, Deserialize)]
#[serde(default)]
pub struct SeamDetail {
    pub id: i64,
    pub types: Vec<Type>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub struct CteDetail {
    pub cte: u64,
}

/// The first row, by `sorts`, of those alike in `targets`.
#[derive(Default, Deserialize)]
#[serde(default)]
pub struct DistinctDetail {
    pub targets: Vec<Expression>,
    pub sorts: Vec<SortField>,
}

/// A write, whose expressions are over the columns of its table, then its source's. A key of two words may be spelled
/// either way, as in protobuf's JSON.
#[derive(Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Write {
    /// `None` for the link's own.
    #[serde(deserialize_with = "unless_empty")]
    pub catalog: Option<String>,
    pub schema: String,
    pub table: String,
    verb: Verb,
    merge: bool,
    #[serde(alias = "on_conflict")]
    on_conflict: i64,
    #[serde(alias = "target_columns")]
    target_columns: Vec<String>,
    #[serde(alias = "source_width")]
    source_width: usize,
    condition: Option<Expression>,
    #[serde(alias = "set_columns")]
    set_columns: Vec<String>,
    values: Vec<Expression>,
    returning: Vec<String>,
    actions: Vec<Clause>,
}

impl Default for Write {
    fn default() -> Self {
        Self {
            catalog: None,
            schema: "main".to_owned(),
            table: String::new(),
            verb: Verb::default(),
            merge: false,
            on_conflict: 0,
            target_columns: Vec::new(),
            source_width: 0,
            condition: None,
            set_columns: Vec::new(),
            values: Vec::new(),
            returning: Vec::new(),
            actions: Vec::new(),
        }
    }
}

fn unless_empty<'de, D: Deserializer<'de>>(name: D) -> Result<Option<String>, D::Error> {
    String::deserialize(name).map(|name| (!name.is_empty()).then_some(name))
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(from = "i64")]
enum Verb {
    Insert,
    Update,
    Delete,
    #[default]
    Create,
}

impl From<i64> for Verb {
    fn from(number: i64) -> Self {
        match number {
            1 => Self::Insert,
            2 => Self::Update,
            3 => Self::Delete,
            _ => Self::Create,
        }
    }
}

/// Of a MERGE.
#[derive(Deserialize)]
struct Clause {
    when: ClauseWhen,
    #[serde(rename = "type")]
    then: ClauseThen,
    condition: Option<Expression>,
    #[serde(default)]
    columns: Vec<String>,
    #[serde(default)]
    values: Vec<Expression>,
}

#[derive(Clone, Copy, Deserialize)]
enum ClauseWhen {
    #[serde(rename = "WHEN_MATCHED")]
    Matched,
    #[serde(rename = "WHEN_NOT_MATCHED_BY_TARGET")]
    NotMatchedByTarget,
    #[serde(rename = "WHEN_NOT_MATCHED_BY_SOURCE")]
    NotMatchedBySource,
}

#[derive(Clone, Copy, Debug, Deserialize)]
enum ClauseThen {
    #[serde(rename = "MERGE_UPDATE")]
    Update,
    #[serde(rename = "MERGE_DELETE")]
    Delete,
    #[serde(rename = "MERGE_INSERT")]
    Insert,
    #[serde(rename = "MERGE_DO_NOTHING")]
    Nothing,
    #[serde(other)]
    Other,
}

fn detail(kind: &str, body: Json) -> Result<Detail, LinkError> {
    let Some(name) = kind.strip_prefix(CROSSING) else {
        return Err(LinkError::refused(format!("the extension relation {kind:?}")));
    };
    match name {
        "Slice" => serde_json::from_value(body).map(Detail::Slice),
        "Seam" => serde_json::from_value(body).map(Detail::Seam),
        "Write" => serde_json::from_value(body).map(Detail::Write),
        "MaterializedCte" => serde_json::from_value(body).map(Detail::MaterializedCte),
        "CteRef" => serde_json::from_value(body).map(Detail::CteRef),
        "DistinctOn" => serde_json::from_value(body).map(Detail::DistinctOn),
        _ => return Err(LinkError::not_implemented(format!("n6k-fusion does not serve crossing.{name} yet"))),
    }
    .map_err(|e| LinkError::invalid_input(format!("a {name}: {e}")))
}

/// Makes `node` what Substrait's and DataFusion's readers take, and not misread.
///
/// Substrait's takes a relation's `detail` only as bytes: its place in `details`, where it is put.
///
/// `time`, `timestamp` and `timestampTz`, deprecated and all in microseconds: DataFusion's refuses the first and last,
/// and takes `timestamp` for seconds. An untyped null: it has no such type. Bytes, sent as their text with `\xNN`
/// escapes: it would keep the escapes. A list sent as its text: it would make a list of that one text.
fn make_readable(node: &mut Json, details: &mut Vec<Option<Detail>>) -> Result<(), LinkError> {
    let map = match node {
        Json::Object(map) => map,
        Json::Array(items) => return items.iter_mut().try_for_each(|item| make_readable(item, details)),
        _ => return Ok(()),
    };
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
    map.values_mut().try_for_each(|value| make_readable(value, details))?;
    if let Some(body) = map.get_mut("detail") {
        let body = body.take();
        let kind = body.get("@type").and_then(Json::as_str).unwrap_or_default().to_owned();
        let place = base64::engine::general_purpose::STANDARD.encode(details.len().to_le_bytes());
        details.push(Some(detail(&kind, body)?));
        map.insert("detail".to_owned(), json!({ "typeUrl": kind, "value": place }));
    }
    Ok(())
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

pub struct ClientPlan {
    pub extensions: Extensions,
    pub slices: Vec<Slice>,
    details: Vec<Option<Detail>>,
}

/// What runs here as one pipeline.
pub struct Slice {
    pub id: i64,
    pub work: Work,
}

pub enum Work {
    Read(RelRoot),
    /// And its rows, if it has a source.
    Write(Box<Write>, Option<RelRoot>),
}

impl ClientPlan {
    pub fn parse(text: &str) -> Result<Self, LinkError> {
        let mut json: Json = serde_json::from_str(text).map_err(not_a_plan)?;
        let mut details = Vec::new();
        make_readable(&mut json, &mut details)?;
        let plan: proto::Plan = serde_json::from_value(json).map_err(not_a_plan)?;
        let extensions = Extensions::try_from(&plan.extensions)?;
        if !extensions.type_variations.is_empty() {
            return Err(LinkError::not_implemented("n6k-fusion does not serve variations of types"));
        }
        let mut plan_of_details = Self { extensions, slices: Vec::new(), details };
        for relation in plan.relations {
            let slice = plan_of_details.slice(relation, text.len())?;
            plan_of_details.slices.push(slice);
        }
        Ok(plan_of_details)
    }

    /// `most` columns, at most: each takes some of the plan's text.
    fn slice(&mut self, relation: PlanRel, most: usize) -> Result<Slice, LinkError> {
        let not_a_slice = || invalid("a plan's relation is not a Slice");
        let Some(plan_rel::RelType::Root(RelRoot { input: Some(Rel { rel_type: Some(sliced) }), names })) =
            relation.rel_type
        else {
            return Err(not_a_slice());
        };
        let RelType::ExtensionSingle(sliced) = sliced else {
            return Err(not_a_slice());
        };
        let Some(Detail::Slice(SliceDetail { id })) = sliced.detail.and_then(|d| self.take(&d.value)) else {
            return Err(not_a_slice());
        };
        let input = *sliced.input.ok_or_else(|| invalid("Slice has no input"))?;
        let (place, source) = match &input.rel_type {
            Some(RelType::ExtensionSingle(single)) => (single.detail.as_ref().map(|d| d.value.to_vec()), true),
            Some(RelType::ExtensionLeaf(leaf)) => (leaf.detail.as_ref().map(|d| d.value.to_vec()), false),
            _ => (None, false),
        };
        let Some(place) = place.filter(|place| matches!(self.detail(place), Some(Detail::Write(_)))) else {
            return Ok(Slice { id, work: Work::Read(RelRoot { input: Some(input), names }) });
        };
        let Some(Detail::Write(write)) = self.take(&place) else { unreachable!("just seen") };
        let source = match input.rel_type {
            Some(RelType::ExtensionSingle(single)) if source => {
                let input = single.input.ok_or_else(|| invalid("a Write has no input"))?;
                if write.source_width > most {
                    return Err(invalid("a Write has more columns than its plan"));
                }
                let names = (0..write.source_width).map(|i| format!("c{i}")).collect();
                Some(RelRoot { input: Some(*input), names })
            }
            _ => None,
        };
        Ok(Slice { id, work: Work::Write(write, source) })
    }

    fn take(&mut self, place: &[u8]) -> Option<Detail> {
        self.details.get_mut(usize::from_le_bytes(place.try_into().ok()?))?.take()
    }

    /// What a relation says of itself, by the bytes put in place of it.
    pub fn detail(&self, place: &[u8]) -> Option<&Detail> {
        self.details.get(usize::from_le_bytes(place.try_into().ok()?))?.as_ref()
    }

    pub fn writes(&self) -> impl Iterator<Item = &Write> {
        self.slices.iter().filter_map(|slice| match &slice.work {
            Work::Write(write, _) => Some(&**write),
            Work::Read(_) => None,
        })
    }
}

impl Write {
    /// Its table, as it names it.
    pub fn named(&self) -> (Option<String>, String, String) {
        (self.catalog.clone(), self.schema.clone(), self.table.clone())
    }

    pub fn returning(&self) -> bool {
        !self.returning.is_empty()
    }

    /// For the log.
    pub fn verb(&self) -> &'static str {
        match self.verb {
            _ if self.merge => "merge",
            Verb::Insert => "insert",
            Verb::Update => "update",
            Verb::Delete => "delete",
            Verb::Create => "create",
        }
    }

    /// What it does, and to which rows. `target` and `source` are the columns its expressions name. `reader` reaches no
    /// table.
    pub async fn action(
        &self,
        target: &SchemaRef,
        source: Option<&SchemaRef>,
        reader: &Reader<'_>,
    ) -> Result<(Action, Option<Expr>), LinkError> {
        let refuse = |what: &str| Err(LinkError::not_implemented(format!("n6k-fusion does not serve {what}")));
        let scope = Scope { reader, schema: self.scope(target, source)? };
        let condition = scope.maybe(self.condition.as_ref()).await?;
        if self.merge {
            let mut whens = Vec::new();
            for clause in &self.actions {
                let matched = match clause.when {
                    ClauseWhen::Matched => Matched::Both,
                    ClauseWhen::NotMatchedByTarget => Matched::SourceOnly,
                    ClauseWhen::NotMatchedBySource => Matched::TargetOnly,
                };
                let set = || scope.assignments(&clause.columns, &clause.values);
                let then = match clause.then {
                    ClauseThen::Update if matched != Matched::SourceOnly => Then::Update(set().await?),
                    ClauseThen::Delete if matched != Matched::SourceOnly => Then::Delete,
                    ClauseThen::Insert if matched == Matched::SourceOnly => Then::Insert(set().await?),
                    ClauseThen::Nothing => Then::Nothing,
                    other => return refuse(&format!("a MERGE clause that does {other:?}")),
                };
                whens.push(When { matched, condition: scope.maybe(clause.condition.as_ref()).await?, then });
            }
            return Ok((Action::Merge(whens), condition));
        }
        if self.on_conflict != 0 {
            return refuse("this ON CONFLICT");
        }
        let columns = &self.set_columns;
        Ok(match self.verb {
            Verb::Insert => {
                let width = source.map_or(0, |s| s.fields().len());
                let distinct: HashSet<&String> = columns.iter().collect();
                if distinct.len() != columns.len() || width != columns.len() {
                    return Err(invalid("an INSERT names each column it sets once"));
                }
                if let Some(unknown) = columns.iter().find(|c| target.field_with_name(c).is_err()) {
                    return Err(invalid(&format!("an INSERT sets {unknown:?}, which is not a column")));
                }
                (Action::Insert(columns.clone()), None)
            }
            Verb::Update => {
                let set = scope.assignments(columns, &self.values).await?;
                if set.is_empty() {
                    return Err(invalid("an UPDATE sets no column"));
                }
                (Action::Update(set), condition)
            }
            Verb::Delete => (Action::Delete, condition),
            Verb::Create => return refuse("CREATE TABLE AS"),
        })
    }

    /// The columns its expressions name by their place.
    fn scope(&self, target: &SchemaRef, source: Option<&SchemaRef>) -> Result<DFSchema, LinkError> {
        let mut columns = Vec::new();
        for column in &self.target_columns {
            let field = target.field_with_name(column).map_err(|e| LinkError::invalid_input(e.to_string()))?;
            columns.push((Some(TableReference::bare(TARGET)), field.clone().with_nullable(true).into()));
        }
        for (i, field) in source.iter().flat_map(|s| s.fields()).enumerate() {
            let field = field.as_ref().clone().with_name(format!("c{i}")).with_nullable(true);
            columns.push((Some(TableReference::bare(SOURCE)), field.into()));
        }
        Ok(DFSchema::new_with_metadata(columns, HashMap::new())?)
    }
}

struct Scope<'a> {
    reader: &'a Reader<'a>,
    schema: DFSchema,
}

impl Scope<'_> {
    async fn maybe(&self, expression: Option<&Expression>) -> Result<Option<Expr>, LinkError> {
        match expression {
            Some(expression) => self.reader.expression(expression, &self.schema).await.map(Some),
            None => Ok(None),
        }
    }

    async fn assignments(&self, columns: &[String], values: &[Expression]) -> Result<Vec<(String, Expr)>, LinkError> {
        if values.len() != columns.len() {
            return Err(invalid("a write gives each column it sets one value"));
        }
        let mut set = Vec::new();
        for (column, value) in columns.iter().zip(values) {
            set.push((column.clone(), self.reader.expression(value, &self.schema).await?));
        }
        Ok(set)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(name: &str) -> String {
        let path = format!("{}/../../tests/fixtures/plans/{name}.json", env!("CARGO_MANIFEST_DIR"));
        std::fs::read_to_string(path).unwrap()
    }

    fn error(plan: &str) -> LinkError {
        ClientPlan::parse(plan).err().expect("refused")
    }

    #[test]
    fn bytes_from_text() {
        assert_eq!(unescaped("a\\x00\\xFf\\x5Cb").unwrap(), b"a\x00\xff\\b");
        for bad in ["\\", "\\x", "\\x0", "\\n", "\\x+1", "\\x0é"] {
            assert!(unescaped(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn key_spelled_in_two_ways_is_refused() {
        let twice =
            fixture("scan").replace("\"namedTable\"", "\"named_table\":{\"names\":[\"a\",\"b\"]},\"namedTable\"");
        assert!(error(&twice).message.contains("duplicate field"), "{}", error(&twice).message);
        let twice = fixture("insert").replace("\"onConflict\"", "\"on_conflict\":1,\"onConflict\"");
        assert!(error(&twice).message.contains("duplicate field"), "{}", error(&twice).message);
    }

    #[test]
    fn unknown_extensions_are_refused() {
        let plan = fixture("scan");
        let error_of = |name: &str| error(&plan.replace("type.googleapis.com/crossing.Slice", name)).exception_type;
        assert_eq!(error_of("type.googleapis.com/crossing.Teleport"), "Not implemented");
        assert_eq!(error_of("type.googleapis.com/other.Slice"), "Permission");
        assert_eq!(error_of(""), "Permission");
    }

    #[test]
    fn write_wider_than_its_plan_is_refused() {
        let wide = fixture("insert").replace("\"sourceWidth\":4", "\"sourceWidth\":1000000000000");
        assert!(error(&wide).message.contains("more columns"), "{}", error(&wide).message);
    }

    #[test]
    fn every_captured_plan_is_read() {
        for (name, verb) in [("scan", None), ("cte", None), ("insert", Some("insert")), ("merge_same", Some("merge"))] {
            let plan = ClientPlan::parse(&fixture(name)).unwrap_or_else(|e| panic!("{name}: {}", e.message));
            assert_eq!(plan.writes().map(Write::verb).next(), verb, "{name}");
        }
    }
}
