use std::sync::LazyLock;

use jsonschema::error::{TypeKind, ValidationErrorKind};
use jsonschema::paths::LocationSegment;
use jsonschema::{JsonType, ValidationError, Validator};
use serde_json::{Map, Number, Value as Json};
use serde_yaml_ng::Value;

#[derive(Clone, Copy, Debug, PartialEq, clap::ValueEnum)]
pub enum Which {
    Connections,
    Perms,
}

const CONNECTIONS: &str = include_str!("../../schema/connections.json");
const PERMS: &str = include_str!("../../schema/perms.json");

struct Compiled {
    schema: Json,
    validator: Validator,
}

fn compiled(text: &str) -> Compiled {
    let schema: Json = serde_json::from_str(text).expect("an embedded schema is JSON");
    let validator = jsonschema::validator_for(&schema).expect("an embedded schema is valid");
    Compiled { schema, validator }
}

static COMPILED: LazyLock<[Compiled; 2]> = LazyLock::new(|| [compiled(CONNECTIONS), compiled(PERMS)]);

impl Which {
    pub fn text(self) -> &'static str {
        match self {
            Self::Connections => CONNECTIONS,
            Self::Perms => PERMS,
        }
    }

    fn compiled(self) -> &'static Compiled {
        &COMPILED[self as usize]
    }
}

/// Each way `text` is not of the schema. They name where, and never a value: one may be a secret.
pub fn problems(which: Which, text: &str) -> Vec<String> {
    let yaml = match serde_yaml_ng::from_str(text) {
        Ok(yaml) => yaml,
        Err(why) => return vec![why.to_string()],
    };
    let mut problems = Vec::new();
    let json = json_of(&mut Vec::new(), yaml, &mut problems);
    let compiled = which.compiled();
    problems.extend(compiled.validator.iter_errors(&json).flat_map(|error| said(&compiled.schema, &error)));
    problems.sort();
    problems
}

/// A null is not given, as to `Fields`.
fn json_of(at: &mut Vec<String>, value: Value, problems: &mut Vec<String>) -> Json {
    match value {
        Value::Null => Json::Null,
        Value::Bool(is) => Json::Bool(is),
        Value::Number(number) => match (number.as_i64(), number.as_u64(), number.as_f64()) {
            (Some(n), _, _) => Json::from(n),
            (_, Some(n), _) => Json::from(n),
            (_, _, n) => n.and_then(Number::from_f64).map_or(Json::Null, Json::Number),
        },
        Value::String(text) => Json::String(text),
        Value::Sequence(items) => Json::Array(
            items
                .into_iter()
                .enumerate()
                .map(|(i, item)| {
                    at.push(i.to_string());
                    let json = json_of(at, item, problems);
                    at.pop();
                    json
                })
                .collect(),
        ),
        Value::Mapping(map) => {
            let mut object = Map::new();
            for (key, value) in map {
                let Value::String(key) = key else {
                    problems.push(prefixed(&at.join("."), "a name must be a string"));
                    continue;
                };
                if value.is_null() {
                    continue;
                }
                at.push(key.clone());
                let json = json_of(at, value, problems);
                at.pop();
                object.insert(key, json);
            }
            Json::Object(object)
        }
        Value::Tagged(tagged) => json_of(at, tagged.value, problems),
    }
}

fn prefixed(at: &str, what: &str) -> String {
    if at.is_empty() { what.to_owned() } else { format!("{at}: {what}") }
}

fn dotted(error: &ValidationError<'_>) -> String {
    let segments = error.instance_path().iter().map(|segment| match segment {
        LocationSegment::Property(name) => name.into_owned(),
        LocationSegment::Index(i) => i.to_string(),
    });
    segments.collect::<Vec<_>>().join(".")
}

fn said(schema: &Json, error: &ValidationError<'_>) -> Vec<String> {
    let at = dotted(error);
    let it = if at.is_empty() { "it" } else { &at };
    let one = match error.kind() {
        ValidationErrorKind::Required { property } => {
            let property = property.as_str().unwrap_or_default();
            if at.is_empty() { format!("{property} is missing") } else { format!("{at}.{property} is missing") }
        }
        ValidationErrorKind::AdditionalProperties { unexpected } => {
            let known = known(schema, error.schema_path().as_str());
            let named = unexpected.iter().map(|name| match &known {
                Some(known) => prefixed(&at, &format!("{name:?} is not one of {known}")),
                None => prefixed(&at, &format!("{name:?} is not allowed")),
            });
            return named.collect();
        }
        ValidationErrorKind::Type { kind } => {
            let types: Vec<JsonType> = match kind {
                TypeKind::Single(one) => vec![*one],
                TypeKind::Multiple(set) => set.iter().collect(),
            };
            format!("{it} must be {}", either(&types.into_iter().map(word).collect::<Vec<_>>()))
        }
        ValidationErrorKind::AnyOf { context } => {
            let required: Option<Vec<String>> = context
                .iter()
                .map(|errors| match errors.as_slice() {
                    [one] => match one.kind() {
                        ValidationErrorKind::Required { property } => property.as_str().map(str::to_owned),
                        _ => None,
                    },
                    _ => None,
                })
                .collect();
            match required {
                Some(names) => format!("{it} must have one of {}", either(&names)),
                None => prefixed(&at, &error.masked().to_string()),
            }
        }
        ValidationErrorKind::Constant { expected_value } => match expected_value.as_bool() {
            Some(expected) => format!("{it} may be {expected}, and not {}", !expected),
            None => prefixed(&at, &error.masked().to_string()),
        },
        ValidationErrorKind::MinProperties { limit: 1 } => format!("{it} is empty"),
        _ => prefixed(&at, &error.masked().to_string()),
    };
    vec![one]
}

/// The names that the object holding the `additionalProperties` at `pointer` has.
fn known(schema: &Json, pointer: &str) -> Option<String> {
    let (parent, _) = pointer.rsplit_once('/')?;
    let properties = schema.pointer(parent)?.get("properties")?.as_object()?;
    let names: Vec<&str> = properties.keys().map(String::as_str).collect();
    Some(names.join(", "))
}

fn word(of: JsonType) -> String {
    match of {
        JsonType::Object => "a mapping",
        JsonType::Array => "a list",
        JsonType::String => "a string",
        JsonType::Boolean => "true or false",
        JsonType::Integer => "a whole number",
        JsonType::Number => "a number",
        JsonType::Null => "empty",
    }
    .to_owned()
}

fn either(words: &[String]) -> String {
    match words {
        [] => String::new(),
        [one] => one.clone(),
        [rest @ .., last] => format!("{} or {last}", rest.join(", ")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONNECTIONS_GIVEN: [&str; 13] = [
        "catalogs: { a: { databricks: { host: h, warehouse: w, catalog: main, token: '${PW}' } } }",
        "sources: { dbx: { databricks: { host: h, warehouse: w, client_id: c, client_secret: '${PW}', refresh_token: '${PW}' } } }\n\
         catalogs: { a: dbx.main, b: dbx.other }",
        "catalogs: { a: { mysql: 'mysql://u:${PW}@h:3306' } }",
        "catalogs: { a: { duckdb: a.duckdb } }",
        "sources: { lake: { duckdb: { sql: boot.sql, read_only: true, secrets: { s: { type: s3, key_id: '${PW}' } } } } }\n\
         catalogs: { a: lake, b: lake.other }",
        "catalogs: { a: { postgres: 'postgres://u@h/d' } }",
        "catalogs: { a: { postgres: { host: h, database: d, user: u, password: '${PW}', port: 6000, sslmode: require } } }",
        "catalogs: { a: { postgres: 'postgres://u@h/d', schema_refresh: off, max_downtime: 10m } }",
        "catalogs: { a: { files: { t: { path: t.xlsx, sheet: S, columns: { year: INTEGER } }, s.u: u.parquet } } }",
        "auth: { s3: { profile: prod, access_key_id: '${PW}' }, dropbox: { app_key: k } }\n\
         catalogs: { a: { files: { t: 's3://b/t/*.parquet' } } }",
        "sources: { pg: { postgres: 'postgres://u@h', schema_refresh: 30s }, remote: { n6k: 'n6k://h', max_downtime: 10m } }\n\
         catalogs: { shop: pg.shop, app: remote.app }",
        "catalogs: { a: { n6k: { url: 'n6ks://h', token: '${PW}', catalog: b } } }",
        "catalogs: { a: { postgres: { host: h, user: u, database: d, password: } } }",
    ];

    const PERMS_GIVEN: [&str; 4] = [
        "catalogs: { a: { tables: { '*': { select: true }, s.t: {} } } }",
        "catalogs: { a: { tables: { t: { select: 'x = $y', delete: false, call: true } } } }",
        "catalogs: { a: { tables: { t: { update: { using: u, check: true }, insert: { check: c } } } } }",
        r#"
catalogs:
  a:
    description: Orders
    hints: Join on id
    prompts:
      open:
        description: Open orders
        args: { who: { required: true }, when: {} }
        template: "Open for {{ who }}"
    tables:
      t: { select: true, description: One, hints: h, columns: { id: key }, examples: [SELECT 1] }
"#,
    ];

    #[test]
    fn takes_what_the_parsers_take() {
        for text in CONNECTIONS_GIVEN {
            assert_eq!(problems(Which::Connections, text), Vec::<String>::new(), "{text}");
        }
        for text in PERMS_GIVEN {
            assert_eq!(problems(Which::Perms, text), Vec::<String>::new(), "{text}");
        }
    }

    #[test]
    fn says_every_problem_and_where() {
        let text = "\
nope: 1
catalogs:
  a: { files: { t: { sheet: S } } }
  b: { postgres: { host: h }, files: { t: t } }
  c: {}
  d: { n6k: 'n6k://h', schema_refresh: off }
  e: 7
";
        assert_eq!(
            problems(Which::Connections, text),
            [
                "\"nope\" is not one of auth, sources, catalogs",
                "catalogs.a.files.t.path is missing",
                "catalogs.b.postgres.user is missing",
                "catalogs.b: \"files\" is not one of postgres, limits, schema_refresh, max_downtime",
                "catalogs.c must have one of postgres, files, n6k, duckdb, mysql or databricks",
                "catalogs.d: \"schema_refresh\" is not one of n6k, limits, max_downtime",
                "catalogs.e must be a mapping",
            ]
        );
        let text = "\
catalogs:
  a:
    tables:
      t: { selct: true, insert: { using: u }, update: {}, call: 1 }
      u: { update: { check: false } }
  b: { tables: {} }
";
        assert_eq!(
            problems(Which::Perms, text),
            [
                "catalogs.a.tables.t.call must be true or false",
                "catalogs.a.tables.t.insert.check is missing",
                "catalogs.a.tables.t.insert: \"using\" is not one of check",
                "catalogs.a.tables.t.update must have one of using or check",
                "catalogs.a.tables.t: \"selct\" is not one of select, delete, insert, update, call, description, hints, columns, examples",
                "catalogs.a.tables.u.update.check may be true, and not false",
                "catalogs.b.tables is empty",
            ]
        );
    }

    #[test]
    fn never_says_a_value() {
        for text in [
            "catalogs: { a: { postgres: { host: h, user: u, database: d, password: 12345 } } }",
            "catalogs: { a: { postgres: { host: h, user: u, database: d, password: [12345] } } }",
            "catalogs: { a: { postgres: { host: h, user: u, database: d, port: [12345] } } }",
            "auth: { s3: { secret_access_key: { k: 12345 } } }\ncatalogs: { a: { files: { t: t } } }",
        ] {
            let said = problems(Which::Connections, text);
            assert!(!said.is_empty() && !said.concat().contains("12345"), "{text}: {said:?}");
        }
    }

    #[test]
    fn a_name_is_a_string() {
        assert_eq!(
            problems(Which::Perms, "catalogs: { a: { tables: { 1: {} } } }"),
            ["catalogs.a.tables is empty", "catalogs.a.tables: a name must be a string"]
        );
    }
}
