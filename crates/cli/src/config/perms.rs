use std::collections::BTreeMap;

use n6k_fusion_protocol::provider::{GrantSpec, VerbSpec};
use serde::Serialize;
use serde_yaml_ng::Value;

use crate::config::fields::Fields;

const VERBS: [&str; 5] = ["select", "insert", "update", "delete", "call"];

pub struct Catalog {
    pub grants: Vec<GrantSpec>,
    pub docs: Docs,
}

#[derive(Clone, Default, PartialEq, Serialize)]
pub struct Docs {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub description: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub hints: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub tables: BTreeMap<String, TableDocs>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub prompts: BTreeMap<String, Prompt>,
}

#[derive(Clone, Default, PartialEq, Serialize)]
pub struct TableDocs {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub description: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub hints: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub columns: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub examples: Vec<String>,
}

#[derive(Clone, PartialEq, Serialize)]
pub struct Prompt {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub description: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub args: BTreeMap<String, Argument>,
    pub template: String,
}

#[derive(Clone, PartialEq, Serialize)]
pub struct Argument {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub description: String,
    pub required: bool,
}

/// `schema.name`, or `name` in `main`.
pub fn split_name(name: &str) -> Result<(String, String), String> {
    let parts: Vec<&str> = name.split('.').collect();
    match parts[..] {
        [name] if !name.is_empty() => Ok(("main".to_owned(), name.to_owned())),
        [schema, name] if !schema.is_empty() && !name.is_empty() => Ok((schema.to_owned(), name.to_owned())),
        _ => Err(format!("{name:?} is not a name or schema.name")),
    }
}

pub fn parse(text: &str) -> Result<BTreeMap<String, Catalog>, String> {
    let mut fields = Fields::parse(text)?;
    let catalogs = fields.take("catalogs").ok_or("it has no catalogs")?;
    fields.finish("catalogs")?;
    let catalogs = Fields::new("catalogs", catalogs)?.rest()?;
    if catalogs.is_empty() {
        return Err("it has no catalogs".to_owned());
    }
    catalogs.into_iter().map(|(name, value)| Ok((name.clone(), catalog(Fields::new(name, value)?)?))).collect()
}

fn catalog(mut fields: Fields) -> Result<Catalog, String> {
    let mut docs = Docs {
        description: fields.text("description")?.unwrap_or_default(),
        hints: fields.text("hints")?.unwrap_or_default(),
        ..Docs::default()
    };
    if let Some(prompts) = fields.take("prompts") {
        let at = fields.at("prompts");
        for (name, value) in Fields::new(&at, prompts)?.rest()? {
            docs.prompts.insert(name.clone(), prompt(Fields::new(format!("{at}.{name}"), value)?)?);
        }
    }
    let at = fields.at("tables");
    let tables = fields.take("tables").ok_or_else(|| format!("{at} is missing"))?;
    fields.finish("description, hints, prompts, tables")?;
    let mut grants: Vec<GrantSpec> = Vec::new();
    for (name, value) in Fields::new(&at, tables)?.rest()? {
        let mut fields = Fields::new(format!("{at}.{name}"), value)?;
        let on = if name == "*" { None } else { Some(split_name(&name).map_err(|e| format!("{at}: {e}"))?) };
        if grants.iter().any(|grant| grant.on == on) {
            return Err(format!("{at} has {name} twice"));
        }
        let table = table_docs(&mut fields)?;
        if table != TableDocs::default() {
            docs.tables.insert(name.clone(), table);
        }
        let mut verbs = Vec::new();
        for verb in VERBS {
            let at = fields.at(verb);
            if let Some(rows) = fields.take(verb) {
                verbs.extend(granted(&at, verb, rows)?);
            }
        }
        fields.finish("select, insert, update, delete, call, description, hints, columns, examples")?;
        grants.push(GrantSpec { on, verbs });
    }
    if grants.is_empty() {
        return Err(format!("{at} is empty"));
    }
    Ok(Catalog { grants, docs })
}

/// `None` for every row.
fn filter(at: &str, rows: Value) -> Result<Option<String>, String> {
    match rows {
        Value::Bool(true) => Ok(None),
        Value::String(sql) => Ok(Some(sql)),
        _ => Err(format!("{at} must be true or a filter")),
    }
}

/// `None` if it is not granted.
fn granted(at: &str, verb: &str, rows: Value) -> Result<Option<VerbSpec>, String> {
    let parts = match verb {
        "update" => "using, check",
        "insert" => "check",
        _ => "",
    };
    let (filter, check) = match rows {
        Value::Bool(false) => return Ok(None),
        Value::Mapping(_) if !parts.is_empty() => {
            let mut fields = Fields::new(at, rows)?;
            let using = if verb == "update" { fields.take("using") } else { None };
            let check = fields.take("check");
            fields.finish(parts)?;
            if using.is_none() && check.is_none() {
                return Err(format!("{at} must have one of {parts}"));
            }
            let using = using.map_or(Ok(None), |rows| filter(&format!("{at}.using"), rows))?;
            let check = check.map_or(Ok(using.clone()), |rows| filter(&format!("{at}.check"), rows))?;
            (using, check)
        }
        rows => {
            let both = filter(at, rows).map_err(|_| format!("{at} must be true, false or a filter"))?;
            (both.clone(), both)
        }
    };
    Ok(Some(VerbSpec { verb: verb.to_owned(), filter, check }))
}

fn table_docs(fields: &mut Fields) -> Result<TableDocs, String> {
    let mut docs = TableDocs {
        description: fields.text("description")?.unwrap_or_default(),
        hints: fields.text("hints")?.unwrap_or_default(),
        ..TableDocs::default()
    };
    if let Some(columns) = fields.take("columns") {
        let at = fields.at("columns");
        for (name, value) in Fields::new(&at, columns)?.rest()? {
            let Value::String(text) = value else {
                return Err(format!("{at}.{name} must be a string"));
            };
            docs.columns.insert(name, text);
        }
    }
    if let Some(examples) = fields.take("examples") {
        let wrong = || format!("{} must be a list of strings", fields.at("examples"));
        let Value::Sequence(examples) = examples else {
            return Err(wrong());
        };
        let texts = examples.iter().map(|example| example.as_str().map(str::to_owned).ok_or_else(wrong));
        docs.examples = texts.collect::<Result<_, _>>()?;
    }
    Ok(docs)
}

fn prompt(mut fields: Fields) -> Result<Prompt, String> {
    let template = fields.required("template")?;
    let description = fields.text("description")?.unwrap_or_default();
    let mut prompt = Prompt { description, args: BTreeMap::new(), template };
    if let Some(args) = fields.take("args") {
        let at = fields.at("args");
        for (name, value) in Fields::new(&at, args)?.rest()? {
            let mut fields = Fields::new(format!("{at}.{name}"), value)?;
            let required = match fields.take("required") {
                None => false,
                Some(Value::Bool(required)) => required,
                Some(_) => return Err(format!("{} must be true or false", fields.at("required"))),
            };
            let description = fields.text("description")?.unwrap_or_default();
            fields.finish("description, required")?;
            prompt.args.insert(name, Argument { description, required });
        }
    }
    let at = fields.at("template");
    fields.finish("description, args, template")?;
    let blank = prompt.args.keys().map(|name| (name.clone(), String::new())).collect();
    prompt.rendered(&blank).map_err(|e| format!("{at}: {e}"))?;
    Ok(prompt)
}

impl Prompt {
    /// An argument that is not given is empty.
    pub fn render(&self, given: &BTreeMap<String, String>) -> Result<String, String> {
        if let Some(name) = given.keys().find(|name| !self.args.contains_key(*name)) {
            return Err(format!("there is no argument {name:?}"));
        }
        let values = self.args.iter().map(|(name, argument)| match given.get(name) {
            None if argument.required => Err(format!("the argument {name:?} is required")),
            value => Ok((name.clone(), value.cloned().unwrap_or_default())),
        });
        self.rendered(&values.collect::<Result<_, _>>()?)
    }

    fn rendered(&self, values: &BTreeMap<String, String>) -> Result<String, String> {
        let mut environment = minijinja::Environment::new();
        environment.set_undefined_behavior(minijinja::UndefinedBehavior::Strict);
        environment.render_str(&self.template, values).map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Verb<'a> = (&'a str, Option<&'a str>, Option<&'a str>);

    fn verbs(table: &str) -> Result<Vec<VerbSpec>, String> {
        let mut catalogs = parse(&format!("catalogs: {{ a: {{ tables: {{ t: {table} }} }} }}"))?;
        let grant = catalogs.remove("a").unwrap().grants.remove(0);
        assert_eq!(grant.on, Some(("main".to_owned(), "t".to_owned())));
        Ok(grant.verbs)
    }

    #[test]
    fn grants() {
        let cases: [(&str, &[Verb<'_>]); 8] = [
            ("{ select: true }", &[("select", None, None)]),
            ("{ select: 'x = $y' }", &[("select", Some("x = $y"), Some("x = $y"))]),
            ("{ select: true, delete: false }", &[("select", None, None)]),
            ("{ update: { using: u } }", &[("update", Some("u"), Some("u"))]),
            ("{ update: { check: c } }", &[("update", None, Some("c"))]),
            ("{ update: { using: u, check: true } }", &[("update", Some("u"), None)]),
            ("{ insert: { check: c } }", &[("insert", None, Some("c"))]),
            ("{ call: true }", &[("call", None, None)]),
        ];
        for (table, expected) in cases {
            let verbs = verbs(table).unwrap();
            let verbs = verbs.iter().map(|v| (v.verb.as_str(), v.filter.as_deref(), v.check.as_deref()));
            assert_eq!(verbs.collect::<Vec<_>>(), expected, "{table}");
        }
    }

    #[test]
    fn refuses() {
        for (table, error) in [
            ("{ select: 1 }", "a.tables.t.select must be true, false or a filter"),
            ("{ select: { using: u } }", "a.tables.t.select must be true, false or a filter"),
            ("{ insert: { using: u } }", "a.tables.t.insert: \"using\" is not one of check"),
            ("{ update: {} }", "a.tables.t.update must have one of using, check"),
            ("{ update: { using: 1 } }", "a.tables.t.update.using must be true or a filter"),
        ] {
            assert_eq!(verbs(table).err().as_deref(), Some(error), "{table}");
        }
        let error = verbs("{ selct: true }").err().unwrap();
        assert!(error.starts_with("a.tables.t: \"selct\" is not one of select"), "{error}");
        for (text, error) in [
            ("catalogs: { a: { tables: { a.b.c: {} } } }", "a.tables: \"a.b.c\" is not a name or schema.name"),
            ("catalogs: { a: { tables: { t: {}, main.t: {} } } }", "a.tables has main.t twice"),
            ("catalogs: { a: { tables: {} } }", "a.tables is empty"),
            ("catalogs: {}", "it has no catalogs"),
        ] {
            assert_eq!(parse(text).err().as_deref(), Some(error));
        }
    }

    #[test]
    fn all_and_nothing() {
        let catalogs = parse("catalogs: { a: { tables: { '*': { select: true }, s.t: {} } } }").unwrap();
        let grants = &catalogs["a"].grants;
        assert_eq!((grants[0].on.clone(), grants[0].verbs.len()), (None, 1));
        assert_eq!((grants[1].on.clone(), grants[1].verbs.len()), (Some(("s".to_owned(), "t".to_owned())), 0));
    }

    const PROMPTS: &str = r#"
catalogs:
  a:
    description: Orders
    prompts:
      open:
        args: { who: { required: true }, when: {} }
        template: "Open for {{ who }}{% if when %} since {{ when }}{% endif %}."
    tables:
      t: { select: true, description: One, columns: { id: key }, examples: [SELECT 1] }
"#;

    #[test]
    fn docs() {
        let docs = parse(PROMPTS).unwrap().remove("a").unwrap().docs;
        assert_eq!((docs.description.as_str(), docs.tables["t"].columns["id"].as_str()), ("Orders", "key"));
        let render = |given: &[(&str, &str)]| {
            docs.prompts["open"].render(&given.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect())
        };
        assert_eq!(render(&[("who", "ann")]).unwrap(), "Open for ann.");
        assert_eq!(render(&[("who", "ann"), ("when", "May")]).unwrap(), "Open for ann since May.");
        assert_eq!(render(&[]).unwrap_err(), "the argument \"who\" is required");
        assert_eq!(render(&[("who", "a"), ("x", "b")]).unwrap_err(), "there is no argument \"x\"");
        let error = parse(&PROMPTS.replace("{{ who }}", "{{ whom }}")).err().unwrap();
        assert!(error.starts_with("a.prompts.open.template: "), "{error}");
    }
}
