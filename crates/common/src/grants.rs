//! Which tables, verbs and RPCs a provider's clients have. What a filter is, `V` says: each provider reads its own.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use n6k_fusion_protocol::extension::{ClauseThen, Verb};
use n6k_fusion_protocol::provider::{
    Context, Error, ErrorKind, GrantSpec, Problems, RpcSignature, Table, Unservable, VerbSpec, Write,
};

pub const VERBS: [&str; 4] = ["select", "insert", "update", "delete"];
/// Of an RPC.
const CALL: &str = "call";

type Verbs<V> = HashMap<&'static str, V>;

#[derive(Clone)]
pub struct Grants<V> {
    tables: BTreeMap<(String, String), Verbs<V>>,
    calls: BTreeSet<(String, String)>,
    /// Those granted that cannot be served, and what clients know of them, if anything. No verb of theirs is granted.
    broken: Vec<(Unservable, Option<Table>)>,
}

/// Of nothing.
impl<V> Default for Grants<V> {
    fn default() -> Self {
        Self { tables: BTreeMap::new(), calls: BTreeSet::new(), broken: Vec::new() }
    }
}

/// `name` as SQL means it, were it quoted.
fn unquoted(name: &str) -> String {
    match name.strip_prefix('"').and_then(|name| name.strip_suffix('"')) {
        Some(name) => name.replace("\"\"", "\""),
        None => name.to_owned(),
    }
}

fn known(specs: &[VerbSpec]) -> Result<(), String> {
    let mut granted = HashSet::new();
    for VerbSpec { verb, filter, check } in specs {
        if !granted.insert(verb) {
            return Err(format!("{verb} is granted twice"));
        }
        if verb == CALL && (filter.is_some() || check.is_some()) {
            return Err(format!("{CALL} is granted or not: it has no rows to filter"));
        }
        if verb != CALL && !VERBS.contains(&verb.as_str()) {
            return Err(format!("{verb:?} is not {CALL:?} or one of {VERBS:?}"));
        }
    }
    Ok(())
}

/// Of a context that has no value a grant's `$name` can be: text, a number or a boolean, or nothing.
pub fn lacks(name: &str) -> String {
    format!("the connection's context has no {name:?} that is text, a number or a boolean")
}

/// As `lacks`, for the client.
pub fn needs(name: &str) -> String {
    format!("needs a {name:?} in the connection's context that is text, a number or a boolean")
}

/// Of a statement whose grant needs a `$name` the context lacks.
pub fn unmet(name: &str) -> Error {
    Error::new(ErrorKind::Permission, format!("a grant {}", needs(name)))
}

/// What `$name` is in `context`, as the text of a value, or of a NULL; `None` where `lacks` is so.
pub fn text_of(context: &Context, name: &str) -> Option<Option<String>> {
    Some(Some(match context.get(name)? {
        rmpv::Value::Nil => return Some(None),
        rmpv::Value::Boolean(is) => is.to_string(),
        rmpv::Value::Integer(number) => number.to_string(),
        rmpv::Value::F32(number) => number.to_string(),
        rmpv::Value::F64(number) => number.to_string(),
        rmpv::Value::String(text) => text.as_str()?.to_owned(),
        rmpv::Value::Binary(_) | rmpv::Value::Array(_) | rmpv::Value::Map(_) | rmpv::Value::Ext(..) => return None,
    }))
}

fn message(schema: &str, table: &str, told: &str) -> String {
    format!("\"{schema}.{table}\" cannot be served: {told}")
}

impl<V> Grants<V> {
    /// Those of `specs` that fit `tables` and `rpcs`, each as `reads` makes it, and what does not. One that is there and does not
    /// fit is `broken`; what clients knew of it is of `before`, which this replaces.
    pub fn new(
        tables: &[Table],
        rpcs: &[RpcSignature],
        unservable: &[Unservable],
        specs: Vec<GrantSpec>,
        before: &[Table],
        reads: impl Fn(&Table, &VerbSpec) -> Result<V, String>,
    ) -> (Self, Problems) {
        let mut all = Vec::new();
        let mut own: BTreeMap<(String, String), Vec<VerbSpec>> = BTreeMap::new();
        for GrantSpec { on, verbs } in specs {
            match on {
                None => all.extend(verbs),
                Some(name) => own.entry(name).or_default().extend(verbs),
            }
        }
        let (mut grants, mut problems) = (Self::default(), Problems::new());
        if let Err(why) = known(&all) {
            problems.push(("*".to_owned(), why));
            all.clear();
        }
        let tables: BTreeMap<_, _> = tables.iter().map(|t| ((t.schema.clone(), t.name.clone()), t)).collect();
        let rpcs: BTreeSet<_> = rpcs.iter().map(|rpc| (rpc.schema.clone(), rpc.name.clone())).collect();
        let unserved = unservable.iter().map(|of| (of.schema.clone(), of.name.clone()));
        let names: BTreeSet<_> = own.keys().chain(tables.keys()).chain(&rpcs).cloned().chain(unserved).collect();
        for name in names {
            let (named, specs) = own.get(&name).map_or((false, &all), |own| (true, own));
            let calls = specs.iter().any(|spec| spec.verb == CALL);
            let reaches = specs.iter().any(|spec| spec.verb != CALL);
            let (table, rpc) = (tables.get(&name).copied(), rpcs.contains(&name));
            let bad = unservable.iter().filter(|of| (&of.schema, &of.name) == (&name.0, &name.1));
            let bad = bad.into_iter().find(|of| if of.is_rpc { calls } else { reaches });
            let fits = known(specs).and_then(|()| {
                if let Some(Unservable { why, .. }) = bad {
                    let hint = if named { "" } else { "; to leave it out of \"*\", grant nothing of it by name" };
                    return Err(format!("{why}{hint}"));
                }
                if named && calls && !rpc {
                    return Err("no such RPC to grant".to_owned());
                }
                let Some(table) = table else {
                    if !named || rpc && !reaches {
                        return Ok(Verbs::new());
                    }
                    let unquoted = (unquoted(&name.0), unquoted(&name.1));
                    if unquoted != name && tables.contains_key(&unquoted) {
                        let (schema, table) = unquoted;
                        return Err(format!(
                            "no such table to grant; grants name tables without SQL quotes: write \"{schema}.{table}\""
                        ));
                    }
                    return Err("no such table to grant".to_owned());
                };
                let refused = specs.iter().find(|spec| spec.verb != CALL && !table.verbs.contains(&spec.verb));
                if let Some(VerbSpec { verb, .. }) = refused.filter(|_| named) {
                    let why = table.refused.iter().find(|(of, _)| of == verb).map(|(_, why)| why.as_str());
                    let why = why.unwrap_or("the table does not take it");
                    return Err(format!("{verb} cannot be granted: {why}"));
                }
                let mut verbs = Verbs::new();
                for spec in specs {
                    if let Some(verb) = VERBS.iter().find(|verb| **verb == spec.verb) {
                        verbs.insert(*verb, reads(table, spec).map_err(|why| format!("{verb} {why}"))?);
                    }
                }
                Ok(verbs)
            });
            match fits {
                Ok(verbs) => {
                    if calls && rpc {
                        grants.calls.insert(name.clone());
                    }
                    if !verbs.is_empty() {
                        grants.tables.insert(name, verbs);
                    }
                }
                Err(why) => {
                    problems.push((format!("{}.{}", name.0, name.1), why.clone()));
                    let was = before.iter().find(|t| (&t.schema, &t.name) == (&name.0, &name.1)).filter(|_| named);
                    let told = match (bad, table, was) {
                        (Some(of), ..) => of.told.as_str(),
                        (None, None, None) => continue,
                        (None, None, Some(_)) => "it no longer exists in its source database",
                        (None, Some(_), _) => "its schema changed and no longer fits its grant",
                    };
                    let is_rpc = bad.is_some_and(|of| of.is_rpc);
                    let was = before.iter().find(|t| (&t.schema, &t.name) == (&name.0, &name.1));
                    let known = table.or(was).filter(|_| !is_rpc).cloned().map(|mut table| {
                        table.verbs.retain(|verb| specs.iter().any(|spec| spec.verb == *verb));
                        table
                    });
                    let told = told.to_owned();
                    grants.broken.push((Unservable { schema: name.0, name: name.1, is_rpc, why, told }, known));
                }
            }
        }
        (grants, problems)
    }

    /// Each as `made` makes it, which is given the table and verb it is of.
    pub fn each<W, E>(&self, made: impl Fn(&str, &V) -> Result<W, E>) -> Result<Grants<W>, E> {
        let mut tables = BTreeMap::new();
        for ((schema, table), verbs) in &self.tables {
            let verbs = verbs.iter().map(|(verb, of)| Ok((*verb, made(&format!("{schema}.{table}: {verb}"), of)?)));
            tables.insert((schema.clone(), table.clone()), verbs.collect::<Result<_, E>>()?);
        }
        Ok(Grants { tables, calls: self.calls.clone(), broken: self.broken.clone() })
    }

    /// Grants `verb` of a table too.
    pub fn add(&mut self, schema: &str, table: &str, verb: &'static str, of: V) {
        self.tables.entry((schema.to_owned(), table.to_owned())).or_default().insert(verb, of);
    }

    /// Those of `tables` some verb of is granted, with only those verbs.
    pub fn shown(&self, tables: Vec<Table>) -> Vec<Table> {
        let shown = tables.into_iter().filter_map(|mut table| {
            let granted = self.tables.get(&(table.schema.clone(), table.name.clone()))?;
            table.verbs.retain(|verb| granted.contains_key(verb.as_str()));
            Some(table)
        });
        shown.chain(self.broken.iter().filter_map(|(_, known)| known.clone())).collect()
    }

    /// Those of `rpcs` that are granted.
    pub fn callable(&self, mut rpcs: Vec<RpcSignature>) -> Vec<RpcSignature> {
        rpcs.retain(|rpc| self.calls(&rpc.schema, &rpc.name));
        rpcs
    }

    pub fn calls(&self, schema: &str, rpc: &str) -> bool {
        self.calls.contains(&(schema.to_owned(), rpc.to_owned()))
    }

    pub fn unservable(&self) -> Vec<Unservable> {
        self.broken.iter().map(|(of, _)| of.clone()).collect()
    }

    /// For clients.
    pub fn why_broken(&self, schema: &str, table: &str) -> Option<String> {
        let (broken, _) = self.broken.iter().find(|(of, _)| !of.is_rpc && of.schema == schema && of.name == table)?;
        Some(message(schema, table, &broken.told))
    }

    /// An error if `write`, to a table of the provider's own, does what is not granted.
    pub fn check(&self, write: &Write) -> Result<(), Error> {
        let (schema, table) = (write.schema.as_str(), write.table.as_str());
        if let Some(why) = self.why_broken(schema, table) {
            return Err(Error::invalid(why));
        }
        if !self.tables.contains_key(&(schema.to_owned(), table.to_owned())) || write.catalog.is_some() {
            return Err(Error::refused(format!("the table {:?}", [schema, table])));
        }
        let does = |then: fn(&ClauseThen) -> bool, verb: Verb| match write.merge {
            true => write.actions.iter().any(|clause| then(&clause.then)),
            false => write.verb == verb,
        };
        let inserts = does(|then| matches!(then, ClauseThen::Insert), Verb::Insert);
        // All but an INSERT tell which rows their condition holds for.
        let reads = write.merge || write.returning() || !inserts;
        for (asks, verb, what) in [
            (inserts, "insert", "inserts"),
            (does(|then| matches!(then, ClauseThen::Update), Verb::Update), "update", "updates"),
            (does(|then| matches!(then, ClauseThen::Delete), Verb::Delete), "delete", "deletes"),
            (reads, "select", "this without the select grant"),
        ] {
            if asks && self.get(schema, table, verb).is_none() {
                let message = format!("{schema}.{table} does not take {what}");
                return Err(Error::new(ErrorKind::Permission, message));
            }
        }
        Ok(())
    }

    pub fn get(&self, schema: &str, table: &str, verb: &str) -> Option<&V> {
        self.tables.get(&(schema.to_owned(), table.to_owned()))?.get(verb)
    }
}

/// What grants give of one table or RPC: each verb, with the filter of the rows it reaches and the check of those it
/// writes.
pub struct Given {
    pub schema: String,
    pub name: String,
    pub verbs: Vec<(&'static str, Option<String>, Option<String>)>,
}

impl Grants<VerbSpec> {
    /// Of `tables` and `rpcs`, those of `specs` that fit.
    pub fn of_specs(tables: &[Table], rpcs: &[RpcSignature], specs: Vec<GrantSpec>) -> (Self, Problems) {
        Self::new(tables, rpcs, &[], specs, &[], |_, spec| Ok(spec.clone()))
    }

    pub fn given(&self) -> Vec<Given> {
        let tables = self.tables.iter().filter(|(_, verbs)| !verbs.is_empty()).map(|((schema, name), verbs)| {
            let mut verbs: Vec<_> =
                verbs.iter().map(|(verb, spec)| (*verb, spec.filter.clone(), spec.check.clone())).collect();
            verbs.sort_by_key(|(verb, ..)| VERBS.iter().position(|known| known == verb));
            Given { schema: schema.clone(), name: name.clone(), verbs }
        });
        let calls = self.calls.iter().map(|(schema, name)| Given {
            schema: schema.clone(),
            name: name.clone(),
            verbs: vec![(CALL, None, None)],
        });
        let mut given: Vec<Given> = tables.chain(calls).collect();
        given.sort_by(|a, b| (&a.schema, &a.name).cmp(&(&b.schema, &b.name)));
        given
    }
}
