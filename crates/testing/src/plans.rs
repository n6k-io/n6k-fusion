//! Plans over `main.items (id BIGINT, name VARCHAR, price DOUBLE, cat VARCHAR)`.

use serde_json::{Value as Json, json};

/// How many columns `main.items` has.
pub const WIDTH: usize = 4;

/// A plan the real client sent, from `tests/fixtures/plans`.
pub fn fixture(name: &str) -> Json {
    let path = format!("{}/../../tests/fixtures/plans/{name}.json", env!("CARGO_MANIFEST_DIR"));
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// The captured `insert`, `update` (price + 1 where id = 2) or `delete` (where id = 4), with `detail` in place
/// of its own.
pub fn captured(verb: &str, detail: &[(&str, Json)]) -> Json {
    let mut plan = fixture(verb);
    let sliced = plan.pointer_mut("/relations/0/root/input/extensionSingle/input").unwrap();
    let write = sliced.as_object_mut().unwrap().values_mut().next().unwrap();
    for (key, value) in detail {
        write["detail"][*key] = value.clone();
    }
    plan
}

/// The captured `insert`, of what `source` reads.
pub fn inserting(source: Json) -> Json {
    let mut plan = captured("insert", &[]);
    *plan.pointer_mut("/relations/0/root/input/extensionSingle/input/extensionSingle/input").unwrap() = source;
    plan
}

pub fn nullable_type(kind: &str) -> Json {
    json!({ kind: { "nullability": "NULLABILITY_NULLABLE" } })
}

pub fn field(i: usize) -> Json {
    json!({ "selection": { "directReference": { "structField": { "field": i } }, "rootReference": {} } })
}

pub fn literal(kind: &str, value: impl Into<Json>) -> Json {
    json!({ "literal": { kind: value.into() } })
}

pub fn cast(input: Json, kind: &str) -> Json {
    json!({ "cast": { "type": nullable_type(kind), "input": input, "failureBehavior": "FAILURE_BEHAVIOR_THROW_EXCEPTION" } })
}

/// The functions a plan declares: calling one declares it.
#[derive(Default)]
pub struct Functions(Vec<String>);

impl Functions {
    /// Those the captured UPDATE and DELETE call, numbered as they number them.
    pub fn captured() -> Self {
        Self(vec!["equal".to_owned(), "add".to_owned()])
    }

    pub fn declare(&mut self, name: &str) -> usize {
        let known = self.0.iter().position(|n| n == name);
        1 + known.unwrap_or_else(|| {
            self.0.push(name.to_owned());
            self.0.len() - 1
        })
    }

    pub fn call(&mut self, name: &str, returns: &str, arguments: &[Json]) -> Json {
        let arguments: Vec<Json> = arguments.iter().map(|a| json!({ "value": a })).collect();
        json!({ "scalarFunction": {
            "functionReference": self.declare(name), "outputType": nullable_type(returns), "arguments": arguments
        } })
    }

    pub fn declared_in(&self, mut plan: Json) -> Json {
        plan["extensionUris"] = json!([{ "extensionUriAnchor": 1, "uri": "https://example.com/functions.yaml" }]);
        plan["extensions"] = self
            .0
            .iter()
            .zip(1..)
            .map(|(name, anchor)| {
                json!({ "extensionFunction": { "extensionUriReference": 1, "functionAnchor": anchor, "name": name } })
            })
            .collect();
        plan
    }
}

/// Every row and column of what `source` names, read as `main.items` is.
pub fn read(source: Json) -> Json {
    let types = ["i64", "string", "fp64", "string"].map(nullable_type);
    let mut read = json!({ "baseSchema": {
        "names": ["id", "name", "price", "cat"],
        "struct": { "types": types, "nullability": "NULLABILITY_REQUIRED" }
    } });
    read.as_object_mut().unwrap().append(&mut source.as_object().unwrap().clone());
    json!({ "read": read })
}

pub fn table(names: &[&str]) -> Json {
    read(json!({ "namedTable": { "names": names } }))
}

pub fn filter(input: Json, condition: Json) -> Json {
    json!({ "filter": { "input": input, "condition": condition } })
}

/// `expressions` over an `input` of `width` columns.
pub fn select(input: Json, width: usize, expressions: &[Json]) -> Json {
    let mapping: Vec<usize> = (width..width + expressions.len()).collect();
    json!({ "project": {
        "common": { "emit": { "outputMapping": mapping } }, "input": input, "expressions": expressions
    } })
}

pub fn aggregate(input: Json, function: usize, returns: &str, argument: Json) -> Json {
    let measure = json!({
        "functionReference": function,
        "outputType": nullable_type(returns),
        "phase": "AGGREGATION_PHASE_INITIAL_TO_RESULT",
        "invocation": "AGGREGATION_INVOCATION_ALL",
        "arguments": [{ "value": argument }],
    });
    json!({ "aggregate": { "input": input, "groupings": [], "measures": [{ "measure": measure }] } })
}

/// The plan of a relation of `width` columns.
pub fn query(relation: Json, width: usize) -> Json {
    let names: Vec<String> = (0..width).map(|i| format!("c{i}")).collect();
    json!({
        "version": { "minorNumber": 98, "producer": "crossing" },
        "relations": [{ "root": { "names": names, "input": { "extensionSingle": {
            "input": relation,
            "detail": { "@type": "type.googleapis.com/crossing.Slice", "id": 0, "ordered": true }
        } } } }]
    })
}

/// Every row of `names`, a table like `main.items`.
pub fn all_of(names: &[&str]) -> Json {
    query(table(names), WIDTH)
}
