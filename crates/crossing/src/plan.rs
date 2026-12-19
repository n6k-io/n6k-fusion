//! The client's plan: Substrait, as JSON, with crossing's own extensions. It is made into types here, once.

use std::collections::{HashMap, HashSet};

use base64::Engine;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DFSchema, TableReference};
use datafusion::logical_expr::Expr;
use datafusion_substrait::extensions::Extensions;
use datafusion_substrait::substrait::proto::rel::RelType;
use datafusion_substrait::substrait::proto::{self, Expression, PlanRel, Rel, RelRoot, SortField, Type, plan_rel};
use n6k_fusion_executor_datafusion::functions;
use serde::Deserialize;
use serde::de::IgnoredAny;
use serde_json::{Value as Json, json};

use crate::error::LinkError;
use crate::extension::{self, CROSSING, ClauseThen, ClauseWhen, Seam, Verb};
use crate::reader::Reader;
use crate::types;
use n6k_fusion_core::database::TableInfo;
use n6k_fusion_core::write::{Action, Matched, SOURCE, TARGET, Then, When};

/// A write, as it is read.
pub type Write = extension::Write<Expression, IgnoredAny>;

fn invalid(message: &str) -> LinkError {
    LinkError::invalid_input(message)
}

fn not_a_plan(error: impl std::fmt::Display) -> LinkError {
    LinkError::invalid_input(format!("plan: {error}"))
}

/// Expressions and relations inside one another, as DuckDB's `max_expression_depth`.
pub const MAX_LEVELS: usize = 1000;
/// A level is at most ~5 in JSON: `{"scalarFunction":{"arguments":[{"value":…`.
const MAX_JSON_LEVELS: usize = 8 * MAX_LEVELS;

const LEVELS: &[&str] = &[
    "literal",
    "selection",
    "scalarFunction",
    "windowFunction",
    "ifThen",
    "switchExpression",
    "singularOrList",
    "multiOrList",
    "cast",
    "subquery",
    "nested",
    "enum",
    "dynamicParameter",
    "read",
    "filter",
    "fetch",
    "aggregate",
    "sort",
    "join",
    "project",
    "set",
    "cross",
    "reference",
    "write",
    "ddl",
    "update",
    "extensionSingle",
    "extensionMulti",
    "extensionLeaf",
    "hashJoin",
    "mergeJoin",
    "nestedLoopJoin",
    "window",
    "exchange",
    "expand",
];

fn too_deep() -> LinkError {
    LinkError::invalid_input(format!("a plan nests deeper than {MAX_LEVELS} levels"))
}

fn json_deeper_than(text: &str, most: usize) -> bool {
    let (mut depth, mut in_string, mut escaped) = (0usize, false, false);
    for byte in text.bytes() {
        if in_string {
            match byte {
                _ if escaped => escaped = false,
                b'\\' => escaped = true,
                b'"' => in_string = false,
                _ => {}
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'{' | b'[' => {
                depth += 1;
                if depth > most {
                    return true;
                }
            }
            b'}' | b']' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    false
}

/// What one of crossing's own relations says of itself.
pub enum Detail {
    Slice(extension::Slice),
    Seam(Seam<Type>),
    Write(Box<Write>),
    MaterializedCte(CteDetail),
    CteRef(CteDetail),
    DistinctOn(DistinctDetail),
    Compat(CompatDetail),
}

/// Which reading a relation means, where engines read it differently (IMPLEMENTING.md, Function options).
#[derive(Default, Deserialize)]
#[serde(default)]
pub struct CompatDetail {
    pub options: Vec<CompatOption>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub struct CompatOption {
    pub name: String,
    pub preference: Vec<String>,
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
        "Compat" => serde_json::from_value(body).map(Detail::Compat),
        _ => return Err(LinkError::not_implemented(format!("n6k-fusion does not serve crossing.{name} yet"))),
    }
    .map_err(|e| LinkError::invalid_input(format!("a {name}: {e}")))
}

/// Makes `node` what Substrait's and DataFusion's readers take, and not misread.
///
/// Substrait's takes a relation's `detail` only as bytes: its place in `details`, where it is put.
///
/// A type that `types::unread` tells of. An untyped null: it has no such type.
fn make_readable(node: &mut Json, details: &mut Vec<Option<Detail>>, levels: usize) -> Result<(), LinkError> {
    if let Some(unread) = types::unread(node) {
        *node = types::readable(&unread?);
        return Ok(());
    }
    let map = match node {
        Json::Object(map) => map,
        Json::Array(items) => return items.iter_mut().try_for_each(|item| make_readable(item, details, levels)),
        _ => return Ok(()),
    };
    let levels = match map.keys().next() {
        Some(key) if map.len() == 1 && LEVELS.contains(&key.as_str()) => levels + 1,
        _ => levels,
    };
    if levels > MAX_LEVELS {
        return Err(too_deep());
    }
    if map.get("null").and_then(|t| t.pointer("/userDefined/typeParameters/0/string")) == Some(&json!("\"NULL\"")) {
        map.insert("null".to_owned(), json!({ "string": { "nullability": "NULLABILITY_NULLABLE" } }));
    }
    // Only a join reads an enhancement; what any other relation has would go unread.
    for (relation, body) in map.iter().filter(|(relation, _)| *relation != "join") {
        if body.pointer("/advancedExtension/enhancement").is_some() {
            return Err(LinkError::not_implemented(format!("n6k-fusion reads no enhancement of a {relation}")));
        }
    }
    map.values_mut().try_for_each(|value| make_readable(value, details, levels))?;
    for key in ["detail", "enhancement"] {
        if let Some(body) = map.get_mut(key) {
            let body = body.take();
            let kind = body.get("@type").and_then(Json::as_str).unwrap_or_default().to_owned();
            let place = base64::engine::general_purpose::STANDARD.encode(details.len().to_le_bytes());
            details.push(Some(detail(&kind, body)?));
            map.insert(key.to_owned(), json!({ "typeUrl": kind, "value": place }));
        }
    }
    Ok(())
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
        if json_deeper_than(text, MAX_JSON_LEVELS) {
            return Err(too_deep());
        }
        let mut reading = serde_json::Deserializer::from_str(text);
        reading.disable_recursion_limit();
        let mut json = Json::deserialize(&mut reading).map_err(not_a_plan)?;
        reading.end().map_err(not_a_plan)?;
        let mut details = Vec::new();
        make_readable(&mut json, &mut details, 0)?;
        let plan: proto::Plan = serde_json::from_value(json).map_err(not_a_plan)?;
        let mut extensions = Extensions::try_from(&plan.extensions)?;
        for name in extensions.functions.values_mut() {
            let (called, signature) = name.split_once(':').map_or((name.as_str(), None), |(n, s)| (n, Some(s)));
            if let Some(runs_as) = functions::datafusion_name(called) {
                *name = signature.map_or_else(|| runs_as.to_owned(), |signature| format!("{runs_as}:{signature}"));
            }
        }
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
        let Some(Detail::Slice(extension::Slice { id, .. })) = sliced.detail.and_then(|d| self.take(&d.value)) else {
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

    /// What it does, and to which rows. The columns of `table` and `source` are those its expressions name. `reader`
    /// reaches no table.
    pub async fn action(
        &self,
        table: &TableInfo,
        source: Option<&SchemaRef>,
        reader: &Reader<'_>,
    ) -> Result<(Action, Option<Expr>), LinkError> {
        let refuse = |what: &str| Err(LinkError::not_implemented(format!("n6k-fusion does not serve {what}")));
        let target = &table.readable();
        if self.returning() {
            table.columns.clone().supported()?;
        }
        let schema = self.scope(target, source)?;
        let scope = Scope { reader, schema };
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

    fn on_worker_stack<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
        std::thread::Builder::new().stack_size(64 * 1024 * 1024).spawn(work).unwrap().join().unwrap()
    }

    /// `project_filter` with its `multiply` nested `n` deep: `n + 4` levels.
    fn multiplies(n: usize) -> String {
        let head = r#"{"scalarFunction":{"functionReference":4,"outputType":{"fp64":{"nullability":"NULLABILITY_NULLABLE"}},"arguments":[{"value":"#;
        let leaf = r#"{"selection":{"directReference":{"structField":{"field":0}},"rootReference":{}}}"#;
        let tail = r#"},{"value":{"cast":{"type":{"fp64":{"nullability":"NULLABILITY_NULLABLE"}},"input":{"literal":{"i32":2}},"failureBehavior":"FAILURE_BEHAVIOR_THROW_EXCEPTION"}}}]}}"#;
        let plan = fixture("project_filter");
        let call = format!("{head}{leaf}{tail}");
        assert!(plan.contains(&call));
        plan.replace(&call, &format!("{}{leaf}{}", head.repeat(n), tail.repeat(n)))
    }

    #[test]
    fn plan_as_deep_as_the_limit_is_read() {
        let plan = multiplies(MAX_LEVELS - 4);
        if let Err(e) = on_worker_stack(move || ClientPlan::parse(&plan).map(drop)) {
            panic!("{}", e.message);
        }
    }

    #[test]
    fn plan_deeper_than_the_limit_is_refused() {
        let plan = multiplies(MAX_LEVELS - 3);
        let e = on_worker_stack(move || error(&plan));
        assert_eq!(e.exception_type, "Invalid Input");
        assert!(e.message.contains("deeper than 1000"), "{}", e.message);
    }

    #[test]
    fn json_nested_without_end_is_refused() {
        let e = error(&"[".repeat(1_000_000));
        assert_eq!(e.exception_type, "Invalid Input");
    }
}
