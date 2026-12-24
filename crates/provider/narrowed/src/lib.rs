//! One provider over another, under grants of its own, which read the context of its own connections: see
//! `design-narrowed.md`.

mod beneath;
mod condition;

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_common::types::of_substrait;
use n6k_fusion_common::typing;
use n6k_fusion_protocol::extension::{ClauseThen, Granted, Relation as _, Verb};
use n6k_fusion_protocol::plan::{self, Uses};
use n6k_fusion_protocol::provider::{
    Change, Commits, Context, Declared, Error, ErrorKind, GrantSpec, Problems, Provider, ROW_ID, Rows, RpcSignature,
    Source, Supported, Supports, Table, Transaction, Unbound, Unservable, Written,
};
use n6k_fusion_protocol::substrait::proto::rel::RelType;
use n6k_fusion_protocol::substrait::proto::{self, Expression, PlanRel, Rel, RelRoot, plan_rel};
use n6k_fusion_scan::Scanned;
use n6k_fusion_scan::grants::Grants;
use tokio::runtime::Handle;
use tokio::sync::Mutex;

use crate::beneath::{Beneath, Shared};
use crate::condition::{Condition, and_in};

/// The grants it was given, and what they are.
#[derive(Default)]
struct Given {
    grants: Arc<Grants>,
    specs: Vec<GrantSpec>,
}

/// Nothing of it is granted until `set_grants`.
pub struct Narrowed {
    beneath: RwLock<Arc<dyn Provider>>,
    given: Arc<RwLock<Given>>,
    context: Arc<Context>,
}

impl Narrowed {
    pub fn new(beneath: Arc<dyn Provider>) -> Self {
        Self { beneath: RwLock::new(beneath), given: Arc::default(), context: Arc::default() }
    }

    /// Over `beneath` from now on, under the grants it has, but for those that no longer fit; and those.
    pub fn serve(&self, beneath: Arc<dyn Provider>) -> Problems {
        let before = self.tables();
        *self.beneath.write().expect("beneath lock poisoned") = beneath;
        let specs = self.given.read().expect("grants lock poisoned").specs.clone();
        self.fit(specs, &before)
    }

    fn beneath(&self) -> Arc<dyn Provider> {
        Arc::clone(&self.beneath.read().expect("beneath lock poisoned"))
    }

    fn grants(&self) -> Arc<Grants> {
        Arc::clone(&self.given.read().expect("grants lock poisoned").grants)
    }

    fn fit(&self, specs: Vec<GrantSpec>, before: &[Table]) -> Problems {
        let beneath = self.beneath();
        let (tables, rpcs, unservable) = (beneath.tables(), beneath.rpcs(), beneath.unservable());
        let (grants, problems) = Grants::new(&tables, &rpcs, &unservable, specs.clone(), before);
        *self.given.write().expect("grants lock poisoned") = Given { grants: Arc::new(grants), specs };
        problems
    }
}

#[async_trait]
impl Provider for Narrowed {
    fn tables(&self) -> Vec<Table> {
        self.grants().shown(self.beneath().tables())
    }

    fn unservable(&self) -> Vec<Unservable> {
        self.beneath().unservable().into_iter().chain(self.grants().unservable()).collect()
    }

    async fn set_grants(&self, grants: Vec<GrantSpec>) -> Result<Problems, Error> {
        let before = self.tables();
        Ok(self.fit(grants, &before))
    }

    fn rpcs(&self) -> Vec<RpcSignature> {
        self.grants().callable(self.beneath().rpcs())
    }

    /// What it cannot send on, it runs over the rows of the tables beneath.
    fn supports(&self, asked: &Supports) -> Supported {
        n6k_fusion_scan::supports(asked)
    }

    fn commits(&self) -> Commits {
        self.beneath().commits()
    }

    fn bind(&self, context: &Context) -> Result<Option<Arc<dyn Provider>>, Unbound> {
        self.grants().bound(context)?;
        let beneath = self.beneath();
        let beneath = beneath.bind(context)?.unwrap_or(beneath);
        let (given, context) = (Arc::clone(&self.given), Arc::new(context.clone()));
        Ok(Some(Arc::new(Self { beneath: RwLock::new(beneath), given, context })))
    }

    async fn reopened(&self) -> Result<Option<(Arc<dyn Provider>, Problems)>, Error> {
        let Some((now, mut problems)) = self.beneath().reopened().await? else { return Ok(None) };
        let reopened = Self { beneath: RwLock::new(now), given: Arc::default(), context: Arc::clone(&self.context) };
        let specs = self.given.read().expect("grants lock poisoned").specs.clone();
        for problem in reopened.fit(specs, &self.tables()) {
            if !problems.iter().any(|(name, _)| *name == problem.0) {
                problems.push(problem);
            }
        }
        Ok(Some((Arc::new(reopened), problems)))
    }

    async fn begin(&self, single_read: bool) -> Result<Box<dyn Transaction>, Error> {
        let beneath = self.beneath();
        let on = beneath.begin(single_read).await?;
        let grants =
            self.grants().bound(&self.context).map_err(|unbound| Error::new(ErrorKind::Permission, unbound.told))?;
        let specs = self.given.read().expect("grants lock poisoned").specs.clone();
        let context = Arc::clone(&self.context);
        Ok(Box::new(Begun { on: Arc::new(Mutex::new(on)), beneath, grants, specs, context, working: None }))
    }
}

/// A transaction beneath, under the grants of what began it.
struct Begun {
    on: Shared,
    beneath: Arc<dyn Provider>,
    /// Bound to the connection's context.
    grants: Grants,
    specs: Vec<GrantSpec>,
    context: Arc<Context>,
    /// Of a statement whose changes are worked out here, until its last.
    working: Option<Box<dyn Transaction>>,
}

fn root(plan: proto::Plan) -> Result<(Rel, Vec<String>, Vec<Declared>), Error> {
    let proto::Plan { relations, extensions, .. } = plan;
    let mut relations = relations.into_iter().filter_map(|relation| relation.rel_type);
    let (Some(plan_rel::RelType::Root(RelRoot { input: Some(input), names })), None) =
        (relations.next(), relations.next())
    else {
        return Err(Error::invalid("a plan to read has one relation"));
    };
    Ok((input, names, extensions))
}

fn planned(input: Rel, names: Vec<String>, declared: Vec<Declared>) -> proto::Plan {
    let root = plan_rel::RelType::Root(RelRoot { input: Some(input), names });
    proto::Plan { relations: vec![PlanRel { rel_type: Some(root) }], extensions: declared, ..proto::Plan::default() }
}

/// Of a read, the table it names.
fn read_of(rel: &Rel) -> Option<&Vec<String>> {
    let Some(RelType::Read(read)) = &rel.rel_type else { return None };
    match &read.read_type {
        Some(proto::read_rel::ReadType::NamedTable(table)) => Some(&table.names),
        _ => None,
    }
}

impl Begun {
    fn table(&self, names: &[String]) -> Result<Table, Error> {
        let [schema, name] = names else { return Err(Error::refused(format!("the table {names:?}"))) };
        if let Some(why) = self.grants.why_broken(schema, name) {
            return Err(Error::invalid(why));
        }
        let table = self.beneath.tables().into_iter().find(|table| table.schema == *schema && table.name == *name);
        table.ok_or_else(|| Error::refused(format!("the table {names:?}")))
    }

    /// It applies a `Granted`.
    fn takes_granted(&self) -> bool {
        let asked = Supports { relations: vec![format!("crossing.{}", Granted::<()>::NAME)], ..Supports::default() };
        self.beneath.supports(&asked).relations.first().copied().unwrap_or(false)
    }

    /// The first of what `uses` tells of that the provider beneath does not run.
    fn runs(&self, uses: &Uses) -> bool {
        let types = uses.types.iter().map(|of| of_substrait(of).map(|of| of.to_string()));
        let Ok(types) = types.collect::<Result<Vec<_>, _>>() else { return false };
        let asked = Supports { relations: uses.relations.clone(), functions: uses.functions.clone(), types };
        let Supported { relations, functions, types } = self.beneath.supports(&asked);
        [(&asked.relations, relations), (&asked.functions, functions), (&asked.types, types)]
            .into_iter()
            .all(|(asked, answers)| answers.len() == asked.len() && answers.into_iter().all(|yes| yes))
    }

    /// `rel` with each read of a table a grant here filters under a `Granted`; `None` where one cannot be.
    fn granted(&self, rel: &mut Rel, declared: &mut Vec<Declared>) -> Result<bool, Error> {
        let uses = plan::walk_relation(rel, declared, |_| {})?;
        let mut conditions: HashMap<Vec<String>, Condition> = HashMap::new();
        for names in uses.tables {
            let table = self.table(&names)?;
            let filter = self.grants.select(&table.schema, &table.name);
            let filter = filter.ok_or_else(|| Error::refused(format!("the table {names:?}")))?;
            let Some(filter) = filter else { continue };
            if conditions.contains_key(&names) {
                continue;
            }
            match Condition::new(filter, &table, declared).filter(|_| self.takes_granted()) {
                Some(condition) => drop(conditions.insert(names, condition)),
                None => return Ok(false),
            }
        }
        if conditions.is_empty() {
            return Ok(true);
        }
        let and = and_in(declared);
        plan::cut(rel, declared, &mut |rel| {
            // Of a `Narrowed` above this one: both filters.
            if let Some(RelType::ExtensionSingle(granted)) = &mut rel.rel_type
                && granted.detail.as_ref().is_some_and(|detail| {
                    n6k_fusion_protocol::extension::name_of(detail).is_ok_and(|name| name == Granted::<()>::NAME)
                })
                && let Some(condition) =
                    granted.input.as_deref().and_then(read_of).and_then(|names| conditions.get(names))
            {
                condition.within(granted, and)?;
                return Ok(false);
            }
            let Some(condition) = read_of(rel).and_then(|names| conditions.get(names)) else { return Ok(true) };
            let Some(RelType::Read(read)) = &rel.rel_type else { return Ok(true) };
            *rel = condition.over(read)?;
            Ok(false)
        })?;
        Ok(true)
    }

    /// `written`: the table a write is worked out of, and whether that names its row id.
    fn here(&self, written: Option<(String, String, bool)>) -> Arc<Beneath> {
        Arc::new(Beneath {
            on: Arc::clone(&self.on),
            tables: self.beneath.tables(),
            granted: self.takes_granted(),
            runtime: Handle::current(),
            written,
        })
    }

    /// What narrows the write: a grant here of the rows it reaches or writes, or of those its source reads.
    fn narrows(&self, change: &Change) -> Result<Narrows, Error> {
        let write = &change.write;
        let (schema, table) = (write.schema.as_str(), write.table.as_str());
        let mut verbs = Vec::new();
        if write.merge {
            for clause in &write.actions {
                verbs.push(match clause.then {
                    ClauseThen::Insert => "insert",
                    ClauseThen::Update => "update",
                    ClauseThen::Delete => "delete",
                    ClauseThen::Nothing | ClauseThen::Other => continue,
                });
            }
        } else {
            verbs.push(match write.verb {
                Verb::Insert => "insert",
                Verb::Update => "update",
                Verb::Delete => "delete",
                Verb::Create => return Ok(Narrows::Nothing),
            });
        }
        let filtered = |verb: &str| {
            self.grants.verb(schema, table, verb).is_some_and(|(filter, check)| filter.is_some() || check.is_some())
        };
        let reads = write.merge || write.returning() || !matches!(write.verb, Verb::Insert);
        let shown_in_part = self.grants.select(schema, table).flatten().is_some();
        if verbs.into_iter().any(filtered) || (reads && shown_in_part) {
            return Ok(Narrows::Written);
        }
        let Some(Source::Plan(relation)) = &change.source else { return Ok(Narrows::Nothing) };
        let uses = plan::walk_relation(&mut relation.as_ref().clone(), &change.declared, |_| {})?;
        for names in uses.tables {
            let table = self.table(&names)?;
            if self.grants.select(&table.schema, &table.name).flatten().is_some() {
                return Ok(Narrows::Source);
            }
        }
        Ok(Narrows::Nothing)
    }

    /// `change`, whose source alone a grant here narrows, as the provider beneath is to be sent it: its source's reads
    /// under `Granted`. `None` where it is not to be: one of the write's expressions can fail on a row its source holds,
    /// which the provider beneath could try before it hides that row, or it cannot run it.
    fn sent_whole(&self, mut change: Change) -> Result<Result<Change, Change>, Error> {
        let Some(Source::Plan(relation)) = &change.source else { return Ok(Err(change)) };
        if !self.fails_on_none(&change, relation) {
            return Ok(Err(change));
        }
        let (mut relation, mut declared) = ((**relation).clone(), change.declared.clone());
        if !self.granted(&mut relation, &mut declared)? {
            return Ok(Err(change));
        }
        let mut uses = plan::walk_relation(&mut relation.clone(), &declared, |_| {})?;
        let of_write = plan::walk_write(&mut change.write.clone(), &declared)?;
        uses.functions.extend(of_write.functions);
        if !self.runs(&uses) {
            return Ok(Err(change));
        }
        change.source = Some(Source::Plan(Box::new(relation)));
        change.declared = declared;
        Ok(Ok(change))
    }

    /// Where a statement that writes to the table of `write` is worked out, and its rows then written beneath.
    fn working_on(&self, write: &n6k_fusion_protocol::provider::Write) -> impl Future<Output = Working> + Send + use<> {
        let row_id = write.target_columns.iter().any(|name| name == ROW_ID);
        let here = Scanned::new(self.here(Some((write.schema.clone(), write.table.clone(), row_id))));
        let (specs, context) = (self.specs.clone(), Arc::clone(&self.context));
        async move {
            let problems = here.set_grants_after(specs, &[]);
            if let Some((of, why)) = problems.into_iter().next() {
                return Err(Error::invalid(format!("{of}: {why}")));
            }
            let here: Arc<dyn Provider> = match here.bind(&context) {
                Ok(bound) => bound.unwrap_or_else(|| Arc::new(here)),
                Err(unbound) => return Err(Error::new(ErrorKind::Permission, unbound.told)),
            };
            here.begin(false).await
        }
    }

    /// `change`, which names the row id of a table without a primary key: its rows are written beneath by that.
    fn by_row_id(&self, mut change: Change) -> Result<Change, Error> {
        let write = &mut change.write;
        let table = self.table(&[write.schema.clone(), write.table.clone()])?;
        let names = |name: &String| name == ROW_ID;
        if !table.primary_keys.is_empty() || !table.row_ids || write.target_columns.iter().any(names) {
            return Ok(change);
        }
        let width = write.target_columns.len();
        write.target_columns.push(ROW_ID.to_owned());
        let clauses = write.actions.iter_mut().flat_map(|clause| clause.condition.iter_mut().chain(&mut clause.values));
        for expression in write.condition.iter_mut().chain(&mut write.values).chain(clauses) {
            shifted(expression, width)?;
        }
        Ok(change)
    }

    /// Whether no expression of the write can fail, on any row of its table and `source`.
    fn fails_on_none(&self, change: &Change, source: &Rel) -> bool {
        let tables = self.beneath.tables();
        let columns_of = |schema: &str, name: &str| -> Result<Vec<typing::Column>, Error> {
            let table = tables.iter().find(|table| table.schema == schema && table.name == name);
            let table = table.ok_or_else(|| Error::refused(format!("the table {:?}", [schema, name])))?;
            Ok(condition::columns_of(table).iter().map(typing::Column::served).collect())
        };
        let mut reader = typing::Reader::new(&change.declared, &columns_of);
        let Ok(source) = reader.relation(source) else { return false };
        let write = &change.write;
        let Ok(own) = columns_of(&write.schema, &write.table) else { return false };
        let target = write.target_columns.iter().map(|name| own.iter().find(|column| column.name == *name).cloned());
        let Some(mut input) = target.collect::<Option<Vec<_>>>() else { return false };
        input.extend(source.columns);
        let clauses = write.actions.iter().flat_map(|clause| clause.condition.iter().chain(&clause.values));
        let all = write.condition.iter().chain(&write.values).chain(clauses);
        all.into_iter().all(|expression| reader.expression(expression, &input).is_ok_and(|expr| !expr.can_fail()))
    }
}

/// `expression`, where its columns from `from` on are a place further on. A subquery's own are as they were.
fn shifted(expression: &mut Expression, from: usize) -> Result<(), Error> {
    fn shift(value: &mut serde_json::Value, from: usize) {
        match value {
            serde_json::Value::Object(map) => {
                if let Some(selection) = map.get_mut("selection")
                    && selection.get("rootReference").is_some()
                    && let Some(field) = selection.pointer_mut("/directReference/structField")
                    && let Some(field) = field.as_object_mut()
                {
                    // One of 0 is said by nothing.
                    let at = field.get("field").and_then(serde_json::Value::as_u64).unwrap_or(0);
                    if usize::try_from(at).is_ok_and(|at| at >= from) {
                        field.insert("field".to_owned(), (at + 1).into());
                    }
                }
                for (key, value) in map.iter_mut() {
                    if key != "subquery" {
                        shift(value, from);
                    }
                }
            }
            serde_json::Value::Array(all) => all.iter_mut().for_each(|value| shift(value, from)),
            _ => {}
        }
    }
    let internal = |e: serde_json::Error| Error::new(ErrorKind::Internal, e.to_string());
    let mut said = serde_json::to_value(&*expression).map_err(internal)?;
    shift(&mut said, from);
    *expression = serde_json::from_value(said).map_err(internal)?;
    Ok(())
}

type Working = Result<Box<dyn Transaction>, Error>;

/// What of a write a grant here narrows.
enum Narrows {
    Nothing,
    /// What its source reads alone.
    Source,
    /// The rows it reaches or writes.
    Written,
}

#[async_trait]
impl Transaction for Begun {
    async fn read(&mut self, plan: proto::Plan) -> Result<Rows, Error> {
        let (mut rel, names, mut declared) = root(plan.clone())?;
        if self.granted(&mut rel, &mut declared)? {
            let uses = plan::walk_relation(&mut rel.clone(), &declared, |_| {})?;
            if self.runs(&uses) {
                return self.on.lock().await.read(planned(rel, names, declared)).await;
            }
        }
        n6k_fusion_scan::run(plan, self.here(None), self.grants.clone()).await
    }

    async fn write(&mut self, change: Change) -> Result<Written, Error> {
        self.grants.check(&change.write)?;
        let continued = self.working.take().filter(|_| change.continues);
        let change = match continued {
            Some(_) => change,
            None => match self.narrows(&change)? {
                Narrows::Nothing => return self.on.lock().await.write(change).await,
                Narrows::Source => match self.sent_whole(change)? {
                    Ok(whole) => return self.on.lock().await.write(whole).await,
                    Err(change) => change,
                },
                Narrows::Written => change,
            },
        };
        let change = self.by_row_id(change)?;
        let mut worked = match continued {
            Some(working) => working,
            None => self.working_on(&change.write).await?,
        };
        let more = change.more;
        let written = match worked.write(change).await? {
            Written::Rows(rows) => {
                let batches: Vec<_> = rows.batches.try_collect().await?;
                let batches = futures::stream::iter(batches.into_iter().map(Ok)).boxed();
                Written::Rows(Rows { schema: rows.schema, batches })
            }
            count => count,
        };
        if more {
            self.working = Some(worked);
        } else {
            // What it worked out is written beneath now: what reads after it in this transaction reads it there.
            worked.commit().await?;
        }
        Ok(written)
    }

    async fn call(&mut self, schema: &str, name: &str, args: Vec<(String, rmpv::Value)>) -> Result<Rows, Error> {
        if !self.grants.calls(schema, name) {
            return Err(Error::refused(format!("the function {schema}.{name}")));
        }
        self.on.lock().await.call(schema, name, args).await
    }

    async fn commit(self: Box<Self>) -> Result<(), Error> {
        let on = Arc::try_unwrap(self.on).map_err(|_| Error::new(ErrorKind::Internal, "a read of it goes on"))?;
        on.into_inner().commit().await
    }

    async fn rollback(self: Box<Self>) {
        if let Ok(on) = Arc::try_unwrap(self.on) {
            on.into_inner().rollback().await;
        }
    }
}
