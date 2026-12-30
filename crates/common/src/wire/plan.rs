//! A plan as JSON, which is what a client sends, and one in process: each made of the other.

use crate::functions;
use crate::types::{Type, of_substrait, to_substrait};
use base64::Engine;
use n6k_fusion_protocol::extension::{self, Relation};
use n6k_fusion_protocol::pbjson_types::Any;
use n6k_fusion_protocol::plan;
use n6k_fusion_protocol::provider::{Declared, Error, ROW_ID, Table, Write};
use n6k_fusion_protocol::substrait::proto;
use n6k_fusion_protocol::substrait::proto::expression::mask_expression::StructItem;
use n6k_fusion_protocol::substrait::proto::extensions::simple_extension_declaration::MappingType;
use n6k_fusion_protocol::substrait::proto::rel::RelType;
use n6k_fusion_protocol::substrait::proto::r#type::{I64, Kind, Nullability};
use n6k_fusion_protocol::substrait::proto::{
    ExtensionLeafRel, ExtensionSingleRel, NamedStruct, Plan, PlanRel, ReadRel, Rel, RelRoot, plan_rel,
};
use n6k_fusion_protocol::substrait::version::version_with_producer;
use serde::Deserialize;
use serde_json::{Value as Json, json};

use crate::wire::types;

fn invalid(message: &str) -> Error {
    Error::invalid(message)
}

fn not_a_plan(error: impl std::fmt::Display) -> Error {
    Error::invalid(format!("plan: {error}"))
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

fn too_deep() -> Error {
    Error::invalid(format!("a plan nests deeper than {MAX_LEVELS} levels"))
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

/// Makes `node` what it is in process: a relation's `detail` is bytes, its JSON; and a type is as `types::readable` has
/// it, an untyped null's too.
fn make_readable(node: &mut Json, levels: usize) -> Result<(), Error> {
    if let Some(unread) = types::unread(node) {
        *node = types::readable(&unread?);
        return Ok(());
    }
    let map = match node {
        Json::Object(map) => map,
        Json::Array(items) => return items.iter_mut().try_for_each(|item| make_readable(item, levels)),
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
    map.values_mut().try_for_each(|value| make_readable(value, levels))?;
    for key in ["detail", "enhancement"] {
        if let Some(body) = map.get_mut(key) {
            let Json::Object(mut body) = body.take() else {
                return Err(invalid("an extension relation says nothing"));
            };
            let kind = body.remove("@type").unwrap_or_default();
            if kind == extension::SERIES {
                return Err(Error::not_implemented("n6k-fusion does not serve crossing.Series: it is its own"));
            }
            let bytes = serde_json::to_vec(&body).map_err(not_a_plan)?;
            let value = base64::engine::general_purpose::STANDARD.encode(bytes);
            map.insert(key.to_owned(), json!({ "typeUrl": kind.as_str().unwrap_or_default(), "value": value }));
        }
    }
    Ok(())
}

/// What runs here as one pipeline.
pub struct Slice {
    pub id: i64,
    pub work: Work,
}

impl Slice {
    /// The rows it is sent, where it reads them as a relation among others: `read` is what is put in their place.
    pub fn take_seam(
        &mut self,
        mut read: impl FnMut(&extension::Seam<proto::Type>) -> Result<Rel, Error>,
    ) -> Result<Option<extension::Seam<proto::Type>>, Error> {
        let mut taken = None;
        let mut each = |rel: &mut Rel| {
            let Some(RelType::ExtensionLeaf(leaf)) = &rel.rel_type else { return Ok(true) };
            let Some(detail) = &leaf.detail else { return Ok(true) };
            if extension::name_of(detail)? != extension::Seam::<proto::Type>::NAME {
                return Ok(true);
            }
            let seam = extension::read(detail)?;
            *rel = read(&seam)?;
            match taken.replace(seam) {
                Some(_) => Err(Error::not_implemented("n6k-fusion serves one Seam per slice")),
                None => Ok(false),
            }
        };
        match &mut self.work {
            Work::Read(plan) => {
                for relation in &mut plan.relations {
                    if let Some(plan_rel::RelType::Root(RelRoot { input: Some(input), .. })) = &mut relation.rel_type {
                        plan::cut(input, &plan.extensions, &mut each)?;
                    }
                }
            }
            Work::Write(written) => {
                if let Some(From::Relation(source)) = &mut written.source {
                    plan::cut(source, &written.declared, &mut each)?;
                }
            }
        }
        Ok(taken)
    }
}

pub enum Work {
    Read(Box<Plan>),
    Write(Box<Written>),
}

/// A write, and what its rows are of.
pub struct Written {
    pub write: Write,
    pub declared: Vec<Declared>,
    pub source: Option<From>,
}

pub enum From {
    Relation(Box<Rel>),
    /// Rows that are sent.
    Seam(extension::Seam<proto::Type>),
}

/// The slices of a client's plan, each a plan in process.
pub fn parse(text: &str) -> Result<Vec<Slice>, Error> {
    if json_deeper_than(text, MAX_JSON_LEVELS) {
        return Err(too_deep());
    }
    let mut reading = serde_json::Deserializer::from_str(text);
    reading.disable_recursion_limit();
    let mut json = Json::deserialize(&mut reading).map_err(not_a_plan)?;
    reading.end().map_err(not_a_plan)?;
    make_readable(&mut json, 0)?;
    let mut plan: Plan = serde_json::from_value(json).map_err(not_a_plan)?;
    for declared in &mut plan.extensions {
        if let Some(MappingType::ExtensionFunction(function)) = &mut declared.mapping_type {
            let name = &function.name;
            let (called, signature) = name.split_once(':').map_or((name.as_str(), None), |(n, s)| (n, Some(s)));
            if let Some(named) = functions::substrait_of_duckdb(called) {
                function.name = signature.map_or_else(|| named.to_owned(), |signature| format!("{named}:{signature}"));
            }
        }
    }
    let relations = std::mem::take(&mut plan.relations);
    relations.into_iter().map(|relation| slice(&plan, relation)).collect()
}

/// `plan` is all but the relations.
fn slice(plan: &Plan, relation: PlanRel) -> Result<Slice, Error> {
    let not_a_slice = || invalid("a plan's relation is not a Slice");
    let Some(plan_rel::RelType::Root(RelRoot { input: Some(Rel { rel_type: Some(sliced) }), names })) =
        relation.rel_type
    else {
        return Err(not_a_slice());
    };
    let RelType::ExtensionSingle(sliced) = sliced else {
        return Err(not_a_slice());
    };
    let detail = sliced.detail.ok_or_else(not_a_slice)?;
    match extension::name_of(&detail)? {
        extension::Slice::NAME => {}
        name @ ("Seam" | "Write" | "MaterializedCte" | "CteRef" | "DistinctOn" | "Compat" | "Granted" | "AsOfJoin"
        | "Pivot" | "PositionalJoin" | "Sample") => {
            return Err(invalid(&format!("a plan's relation is a {name}, not a Slice")));
        }
        name => return Err(Error::not_implemented(format!("n6k-fusion does not serve crossing.{name} yet"))),
    }
    let extension::Slice { id, .. } = extension::read(&detail)?;
    let input = *sliced.input.ok_or_else(|| invalid("Slice has no input"))?;
    let writes = |detail: &Option<Any>| {
        detail.as_ref().filter(|detail| extension::name_of(detail).is_ok_and(|name| name == Write::NAME)).cloned()
    };
    let (detail, source) = match input.rel_type {
        Some(RelType::ExtensionSingle(single)) if writes(&single.detail).is_some() => {
            (writes(&single.detail), Some(single.input.ok_or_else(|| invalid("a Write has no input"))?))
        }
        Some(RelType::ExtensionLeaf(leaf)) if writes(&leaf.detail).is_some() => (writes(&leaf.detail), None),
        read => {
            let root = RelRoot { input: Some(Rel { rel_type: read }), names };
            let relations = vec![PlanRel { rel_type: Some(plan_rel::RelType::Root(root)) }];
            return Ok(Slice { id, work: Work::Read(Box::new(Plan { relations, ..plan.clone() })) });
        }
    };
    let source = source.map(|source| match &source.rel_type {
        Some(RelType::ExtensionLeaf(ExtensionLeafRel { detail: Some(detail), .. }))
            if extension::name_of(detail)? == extension::Seam::<proto::Type>::NAME =>
        {
            extension::read(detail).map(From::Seam)
        }
        _ => Ok(From::Relation(source)),
    });
    let written = Written {
        write: extension::read(&detail.ok_or_else(not_a_slice)?)?,
        declared: plan.extensions.clone(),
        source: source.transpose()?,
    };
    Ok(Slice { id, work: Work::Write(Box::new(written)) })
}

/// What `work` reads and writes with every table named in full, of `catalog` where it does not say, each column a client has another
/// name for the type of as its table has it, and `ROW_ID` named where it is read. `tables` are those the client may
/// name. Gives the tables it reads.
pub fn in_full(work: &mut Work, catalog: Option<&str>, tables: &[Table]) -> Result<Vec<Vec<String>>, Error> {
    let mut found = Vec::new();
    let mut of_none = None;
    let table = |read: &mut ReadRel| {
        let names = plan::names(read);
        if names.len() == 2 {
            match catalog {
                Some(catalog) => names.insert(0, catalog.to_owned()),
                None => of_none = Some(names.join(".")),
            }
        }
        found.push(names.clone());
        let table = tables.iter().find(|table| {
            [table.catalog.as_deref(), Some(&table.schema), Some(&table.name)]
                .into_iter()
                .eq(names.iter().map(|n| Some(n.as_str())))
        });
        if let Some(table) = table {
            if let Some(columns) = &mut read.base_schema {
                with_own_types(columns, table);
            }
            if table.row_ids {
                name_row_id(read);
            }
        }
    };
    match work {
        Work::Read(plan) => drop(plan::walk(plan, table)?),
        Work::Write(written) => {
            if written.write.catalog.is_none() {
                let write = &written.write;
                let catalog = catalog.ok_or_else(|| no_catalog(&format!("{}.{}", write.schema, write.table)))?;
                written.write.catalog = Some(catalog.to_owned());
            }
            if let Some(From::Relation(source)) = &mut written.source {
                plan::walk_relation(source, &written.declared, table)?;
            }
        }
    }
    match of_none {
        Some(name) => Err(no_catalog(&name)),
        None => Ok(found),
    }
}

fn no_catalog(table: &str) -> Error {
    Error::invalid(format!("the plan does not say which database {table} is of"))
}

/// Adds it to the columns of `read`, which a client leaves out, if that projects the place after the last of them.
fn name_row_id(read: &mut ReadRel) {
    let Some(schema) = &mut read.base_schema else { return };
    let past = |item: &StructItem| usize::try_from(item.field) == Ok(schema.names.len());
    let select = read.projection.as_ref().and_then(|projection| projection.select.as_ref());
    if select.is_some_and(|select| select.struct_items.iter().any(past)) {
        let row_id = I64 { nullability: Nullability::Nullable.into(), ..I64::default() };
        let row_id = proto::Type { kind: Some(Kind::I64(row_id)) };
        schema.names.push(ROW_ID.to_owned());
        schema.r#struct.get_or_insert_default().types.push(row_id);
    }
}

/// Takes it off again.
fn unname_row_id(read: &mut ReadRel) {
    let Some(schema) = &mut read.base_schema else { return };
    if schema.names.last().is_some_and(|name| name == ROW_ID) {
        schema.names.pop();
        schema.r#struct.as_mut().and_then(|of| of.types.pop());
    }
}

fn with_own_types(columns: &mut NamedStruct, table: &Table) {
    for (name, given) in columns.names.iter().zip(columns.r#struct.iter_mut().flat_map(|of| &mut of.types)) {
        let own = table.columns.field_with_name(name).ok().and_then(|field| Type::try_from(field).ok());
        let Some(own) = own else { continue };
        if types::to_client(&own).is_some_and(|called| of_substrait(given) == Ok(called)) {
            *given = to_substrait(&own);
        }
    }
}

/// `slices` as a client says them, which call the functions `declared`.
pub fn said(slices: Vec<Slice>, declared: Vec<Declared>) -> Result<Json, Error> {
    let over = |input: Rel, detail: Any| {
        let over = ExtensionSingleRel { input: Some(Box::new(input)), detail: Some(detail), common: None };
        Rel { rel_type: Some(RelType::ExtensionSingle(Box::new(over))) }
    };
    let leaf = |detail: Any| Rel {
        rel_type: Some(RelType::ExtensionLeaf(ExtensionLeafRel { detail: Some(detail), common: None })),
    };
    // Of a plan made elsewhere, its own.
    let version = slices.iter().find_map(|slice| match &slice.work {
        Work::Read(plan) => plan.version.clone(),
        Work::Write(_) => None,
    });
    let version = version.unwrap_or_else(|| version_with_producer("n6k-fusion"));
    let relations = slices.into_iter().map(|Slice { id, work }| {
        let (input, names) = match work {
            Work::Read(mut plan) => {
                plan::walk(&mut plan, unname_row_id)?;
                match plan.relations.pop().and_then(|relation| relation.rel_type) {
                    Some(plan_rel::RelType::Root(RelRoot { input: Some(input), names })) => (input, names),
                    _ => return Err(invalid("a plan to send has one relation, at its root")),
                }
            }
            Work::Write(written) => {
                let Written { write, declared, source } = *written;
                let names = match write.returning.len() {
                    0 => vec!["c0".to_owned()],
                    width => (0..width).map(|i| format!("c{i}")).collect(),
                };
                let input = match source {
                    None => leaf(write.any()),
                    Some(From::Seam(seam)) => over(leaf(seam.any()), write.any()),
                    Some(From::Relation(mut relation)) => {
                        plan::walk_relation(&mut relation, &declared, unname_row_id)?;
                        over(*relation, write.any())
                    }
                };
                (input, names)
            }
        };
        let input = over(input, extension::Slice { id, ordered: true }.any());
        Ok(PlanRel { rel_type: Some(plan_rel::RelType::Root(RelRoot { input: Some(input), names })) })
    });
    let relations = relations.collect::<Result<Vec<_>, Error>>()?;
    let plan = Plan { version: Some(version), relations, extensions: declared, ..Plan::default() };
    let mut json = serde_json::to_value(plan).map_err(not_a_plan)?;
    say(&mut json)?;
    Ok(json)
}

/// The inverse of `make_readable`.
fn say(node: &mut Json) -> Result<(), Error> {
    if let Some(said) = types::said_of(node) {
        *node = said;
        return Ok(());
    }
    let map = match node {
        Json::Object(map) => map,
        Json::Array(items) => return items.iter_mut().try_for_each(say),
        _ => return Ok(()),
    };
    // An empty list is left out, and without names it is read as a STRUCT.
    if let Some(Json::Object(schema)) = map.get_mut("baseSchema") {
        schema.entry("names").or_insert_with(|| json!([]));
    }
    for key in ["detail", "enhancement"] {
        let Some(detail) = map.get_mut(key) else { continue };
        let text = |key: &str| detail.get(key).and_then(Json::as_str).unwrap_or_default().to_owned();
        let bytes = base64::engine::general_purpose::STANDARD.decode(text("value")).map_err(not_a_plan)?;
        let mut reading = serde_json::Deserializer::from_slice(&bytes);
        reading.disable_recursion_limit();
        let mut body = Json::deserialize(&mut reading).map_err(not_a_plan)?;
        body["@type"] = text("typeUrl").into();
        *detail = body;
    }
    map.values_mut().try_for_each(say)
}

#[cfg(test)]
mod tests {
    use n6k_fusion_protocol::provider::ErrorKind;

    use super::*;

    fn fixture(name: &str) -> String {
        let path = format!("{}/../../tests/fixtures/plans/{name}.json", env!("CARGO_MANIFEST_DIR"));
        std::fs::read_to_string(path).unwrap()
    }

    fn error(plan: &str) -> Error {
        parse(plan).err().expect("refused")
    }

    #[test]
    fn key_spelled_in_two_ways_is_refused() {
        let twice =
            fixture("scan").replace("\"namedTable\"", "\"named_table\":{\"names\":[\"a\",\"b\"]},\"namedTable\"");
        assert!(error(&twice).message.contains("duplicate field"), "{}", error(&twice).message);
    }

    #[test]
    fn unknown_extensions_are_refused() {
        let plan = fixture("scan");
        let error_of = |name: &str| error(&plan.replace("type.googleapis.com/crossing.Slice", name)).kind;
        assert_eq!(error_of("type.googleapis.com/crossing.Teleport"), ErrorKind::NotImplemented);
        assert_eq!(error_of(extension::SERIES), ErrorKind::NotImplemented);
        assert_eq!(error_of("type.googleapis.com/other.Slice"), ErrorKind::Permission);
        assert_eq!(error_of(""), ErrorKind::Permission);
    }

    #[test]
    fn a_series_is_refused_wherever_it_is() {
        let series = json!({ "extensionSingle": {
            "input": { "read": { "namedTable": { "names": ["main", "t"] } } },
            "detail": { "@type": extension::SERIES, "at": 0, "inclusive": true }
        } });
        let filter = json!({ "filter": { "input": series, "condition": { "literal": { "boolean": true } } } });
        for within in [series, filter] {
            let plan = json!({ "relations": [{ "root": { "names": ["n"], "input": { "extensionSingle": {
                "input": within,
                "detail": { "@type": "type.googleapis.com/crossing.Slice" }
            } } } }] });
            let refused = error(&plan.to_string());
            assert_eq!(refused.kind, ErrorKind::NotImplemented);
            assert!(refused.message.contains("crossing.Series"), "{}", refused.message);
        }
    }

    #[test]
    fn a_row_without_columns_is_read_as_it_was_sent() {
        let plan = json!({ "relations": [{ "root": { "names": ["x"], "input": { "project": {
            "input": { "read": {
                "baseSchema": { "struct": { "nullability": "NULLABILITY_REQUIRED" } },
                "virtualTable": { "expressions": [{}] }
            } },
            "expressions": [{ "literal": { "i64": "1" } }]
        } } } }] });
        let plan: Plan = serde_json::from_value(plan).unwrap();
        let slice = Slice { id: 0, work: Work::Read(Box::new(plan.clone())) };
        let sent = said(vec![slice], Vec::new()).unwrap();
        let Work::Read(read) = parse(&sent.to_string()).unwrap().remove(0).work else { panic!("a write") };
        assert_eq!(read.relations, plan.relations);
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
        if let Err(e) = on_worker_stack(move || parse(&plan).map(drop)) {
            panic!("{}", e.message);
        }
    }

    #[test]
    fn plan_deeper_than_the_limit_is_refused() {
        let plan = multiplies(MAX_LEVELS - 3);
        let e = on_worker_stack(move || error(&plan));
        assert_eq!(e.kind, ErrorKind::Invalid);
        assert!(e.message.contains("deeper than 1000"), "{}", e.message);
    }

    #[test]
    fn json_nested_without_end_is_refused() {
        let e = error(&"[".repeat(1_000_000));
        assert_eq!(e.kind, ErrorKind::Invalid);
    }

    #[test]
    fn a_long_decimal_keeps_its_digits() {
        let long = "2.3636507977497114";
        for (name, times) in [("project_filter", 2), ("update", 1)] {
            let text =
                fixture(name).replace(r#"{"literal":{"i32":2}}"#, &format!(r#"{{"literal":{{"fp64":{long}}}}}"#));
            assert_eq!(text.matches(long).count(), times, "{name}");
            let once = said(parse(&text).unwrap(), Vec::new()).unwrap().to_string();
            assert_eq!(once.matches(long).count(), times, "{name}: {once}");
        }
    }

    /// Of each captured plan.
    #[test]
    fn what_is_said_is_read_as_it_was() {
        for name in [
            "scan",
            "agg",
            "cte",
            "in_like_case",
            "limit_sort",
            "project_filter",
            "window",
            "insert",
            "update",
            "delete",
            "merge_same",
            "update_from_same",
            "delete_using_same",
        ] {
            let text = fixture(name);
            let given: Json = serde_json::from_str(&text).unwrap();
            let declared: Plan = serde_json::from_value(json!({ "extensions": given["extensions"] })).unwrap();
            let once = said(parse(&text).unwrap(), declared.extensions.clone()).unwrap();
            assert!(!once.to_string().contains("typeUrl"), "{name}: {once}");
            let twice = said(parse(&once.to_string()).unwrap(), declared.extensions).unwrap();
            assert_eq!(once, twice, "{name}");
            let kind = |json: &Json| {
                let input = json.pointer("/relations/0/root/input/extensionSingle/input").unwrap();
                input.as_object().unwrap().keys().next().cloned()
            };
            assert_eq!(kind(&once), kind(&given), "{name}");
        }
    }

    /// `rowid`, which `main.t (a)` has.
    #[test]
    fn row_id_is_named_here_and_not_there() {
        let read = |place: usize| {
            json!({ "relations": [{ "root": { "names": ["c0"], "input": { "extensionSingle": {
                "detail": { "@type": "type.googleapis.com/crossing.Slice", "id": 0 },
                "input": { "read": {
                    "baseSchema": { "names": ["a"], "struct": { "types": [types::said(&Type::Text)] } },
                    "projection": { "select": { "structItems": [{ "field": place }] } },
                    "namedTable": { "names": ["main", "t"] }
                } }
            } } } }] })
        };
        let table = |row_ids| Table {
            catalog: Some("d".to_owned()),
            schema: "main".to_owned(),
            name: "t".to_owned(),
            columns: std::sync::Arc::new(arrow::datatypes::Schema::empty()),
            primary_keys: Vec::new(),
            unique_keys: Vec::new(),
            row_ids,
            verbs: Vec::new(),
            reading_can_fail: false,
            refused: Vec::new(),
            comment: None,
            column_comments: std::collections::BTreeMap::new(),
        };
        for (place, row_ids, named) in [(0, true, false), (1, true, true), (1, false, false)] {
            let mut slices = parse(&read(place).to_string()).unwrap();
            assert_eq!(in_full(&mut slices[0].work, Some("d"), &[table(row_ids)]).unwrap(), [["d", "main", "t"]]);
            let Work::Read(plan) = &slices[0].work else { panic!("a write") };
            assert_eq!(serde_json::to_string(plan).unwrap().contains(ROW_ID), named, "{place}");
            assert!(!said(slices, Vec::new()).unwrap().to_string().contains(ROW_ID), "{place}");
        }
    }

    /// A client without DuckDB's json extension calls JSON VARCHAR.
    #[test]
    fn json_a_client_calls_text_is_read_as_json() {
        let plan = json!({ "relations": [{ "root": { "names": ["c0"], "input": { "extensionSingle": {
            "detail": { "@type": "type.googleapis.com/crossing.Slice", "id": 0 },
            "input": { "read": {
                "baseSchema": { "names": ["j"], "struct": { "types": [types::said(&Type::Text)] } },
                "namedTable": { "names": ["main", "t"] }
            } }
        } } } }] });
        let columns = crate::types::Columns::new(vec![crate::types::Column::new("j", Type::Json, true)]);
        let table = Table {
            catalog: Some("d".to_owned()),
            schema: "main".to_owned(),
            name: "t".to_owned(),
            columns: std::sync::Arc::clone(columns.arrow()),
            primary_keys: Vec::new(),
            unique_keys: Vec::new(),
            row_ids: false,
            verbs: Vec::new(),
            reading_can_fail: false,
            refused: Vec::new(),
            comment: None,
            column_comments: std::collections::BTreeMap::new(),
        };
        let mut slices = parse(&plan.to_string()).unwrap();
        in_full(&mut slices[0].work, Some("d"), &[table]).unwrap();
        let Work::Read(plan) = &slices[0].work else { panic!("a write") };
        let mut read = None;
        plan::walk(&mut plan.as_ref().clone(), |of| read = of.base_schema.clone()).unwrap();
        let given = &read.unwrap().r#struct.unwrap().types[0];
        assert_eq!(of_substrait(given), Ok(Type::Json));
    }

    /// Types, and expressions in a detail.
    #[test]
    fn every_type_is_said_as_a_client_says_it() {
        for name in
            ["TIME", "TIMESTAMP", "TIMESTAMP_NS", "TIMESTAMPTZ", "UUID", "UBIGINT", "HUGEINT", "INTERVAL", "TIME[]"]
        {
            let of: Type = name.parse().unwrap();
            let detail = extension::DistinctOn {
                targets: vec![
                    serde_json::from_value(types::cast(json!({ "literal": { "string": "x" } }), &types::readable(&of)))
                        .unwrap(),
                ],
                sorts: Vec::new(),
            };
            let input = Rel {
                rel_type: Some(RelType::ExtensionSingle(Box::new(ExtensionSingleRel {
                    detail: Some(detail.any()),
                    input: Some(Box::new(
                        serde_json::from_value(json!({ "read": { "namedTable": { "names": ["t"] } } })).unwrap(),
                    )),
                    ..Default::default()
                }))),
            };
            let root = plan_rel::RelType::Root(RelRoot { input: Some(input), names: Vec::new() });
            let version = Some(version_with_producer("a client"));
            let plan = Plan { version, relations: vec![PlanRel { rel_type: Some(root) }], ..Plan::default() };
            let said = said(vec![Slice { id: 0, work: Work::Read(Box::new(plan.clone())) }], Vec::new()).unwrap();
            let to = said
                .pointer("/relations/0/root/input/extensionSingle/input/extensionSingle/detail/targets/0/cast/type");
            assert_eq!(to, Some(&types::said(&of)), "{said}");
            let Work::Read(again) = &parse(&said.to_string()).unwrap()[0].work else { panic!("a write") };
            assert_eq!(**again, plan, "{name}");
        }
    }
}
