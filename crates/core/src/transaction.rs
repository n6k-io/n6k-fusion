//! A client's transaction over a server's providers.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_common::memory::RowReservation;
use n6k_fusion_protocol::plan::{self, Uses};
use n6k_fusion_protocol::provider::{
    Change, Commits, Declared, Error, ErrorKind, Provider, Rows, Source, Supports, Transaction, Write, Written,
};
use n6k_fusion_protocol::substrait::proto::{self, Rel, plan_rel};
use n6k_fusion_scan::grants::Grants;
use tokio::sync::Mutex as AsyncMutex;

use crate::parts::{self, Reading, Readings, Shared, over};
use crate::split::{self, Answers, PARTS, Splitter, check, read_of, unqualify};
use crate::{Core, of_provider};

/// Of one provider.
struct Opened {
    /// Which that was: one served in its place has its own grants.
    provider: Arc<dyn Provider>,
    on: Shared,
    single_read: bool,
}

pub struct Begun {
    of: Core,
    single_read: bool,
    /// By the provider's name, once it is first read.
    open: BTreeMap<String, Opened>,
    /// The one provider it has written, and how that commits.
    written: Option<(String, Commits)>,
    /// All but the relations of the plan it reads now, which each plan it sends is as.
    template: proto::Plan,
}

/// What a plan is found to read, once it may.
struct Admitted {
    uses: Uses,
}

impl Begun {
    pub fn new(of: Core, single_read: bool) -> Self {
        Self { of, single_read, open: BTreeMap::new(), written: None, template: proto::Plan::default() }
    }

    /// That of the provider served as `name`, begun if it is not yet.
    async fn transaction(
        &mut self,
        name: &str,
        provider: Arc<dyn Provider>,
        single_read: bool,
    ) -> Result<Shared, Error> {
        let begin = async || {
            let begun = provider.begin(single_read).await.map_err(|error| of_provider(name, &[], error))?;
            Ok::<_, Error>(Arc::new(AsyncMutex::new(Some(begun))))
        };
        // Rows lent for one statement are let go of after it.
        if self.of.is_lent(name) {
            return begin().await;
        }
        let wrote = self.written.as_ref().is_some_and(|(written, _)| written == name);
        // One it has written to goes on as it began, though another is served in its place.
        let kept = self.open.get(name).filter(|open| wrote || Arc::ptr_eq(&open.provider, &provider));
        if let Some(open) = kept
            && (!open.single_read || single_read)
        {
            return Ok(Arc::clone(&open.on));
        }
        let on = begin().await?;
        let opened = Opened { provider: Arc::clone(&provider), on: Arc::clone(&on), single_read };
        if let Some(replaced) = self.open.insert(name.to_owned(), opened) {
            end(&replaced.on).await;
        }
        Ok(on)
    }

    /// Without transactions, a read would miss what was written.
    fn may_read(&self, name: &str) -> Result<(), Error> {
        match &self.written {
            Some((written, Commits::Alone)) if written == name => Err(again(name)),
            _ => Ok(()),
        }
    }

    /// Before a write to what is served as `name`. Without transactions, it is written once, at COMMIT, and alone: should
    /// another write then fail, it could not be undone.
    fn claim(&mut self, name: &str, commits: Commits) -> Result<(), Error> {
        let Some((before, committing)) = &self.written else {
            self.written = Some((name.to_owned(), commits));
            return Ok(());
        };
        let refused = |why: String| {
            let what = format!("cannot write to {before:?} and {name:?} in one transaction: {why}");
            Err(Error::new(ErrorKind::Transaction, what))
        };
        match (before == name, committing, commits) {
            (true, Commits::Transactions, _) => Ok(()),
            (true, Commits::Alone, _) => Err(again(name)),
            (false, Commits::Alone, _) => refused(format!("{before:?} does not support transactions")),
            (false, _, Commits::Alone) => refused(format!("{name:?} does not support transactions")),
            (false, ..) => refused("that needs two-phase commit, which n6k-fusion does not do yet".to_owned()),
        }
    }

    /// What `rel` uses, once the client may read each table it names.
    fn admit(&self, rel: &mut Rel, declared: &[Declared]) -> Result<Admitted, Error> {
        let uses = plan::walk_relation(rel, declared, |_| {})?;
        for names in &uses.tables {
            let known = matches!(&names[..], [catalog, _, _] if self.of.named(catalog).is_some());
            if !known {
                return Err(Error::refused(format!("the table {names:?}")));
            }
            self.may_read(&names[0])?;
        }
        Ok(Admitted { uses })
    }

    /// The rows of `relation`, which is `admitted`: of one provider, as it came.
    async fn rows(
        &mut self,
        relation: Rel,
        names: Vec<String>,
        declared: &[Declared],
        admitted: Admitted,
    ) -> Result<Rows, Error> {
        let Admitted { uses } = admitted;
        let mut catalogs: Vec<&String> = uses.tables.iter().map(|names| &names[0]).collect();
        catalogs.dedup();
        let mut refused = None;
        let mut tried = false;
        if let [catalog] = &catalogs[..] {
            let provider = self.of.named(catalog).ok_or_else(|| Error::refused(format!("the catalog {catalog:?}")))?;
            match check(catalog, &*provider, &uses).await {
                Ok(()) => {
                    let on = self.transaction(catalog, provider, self.single_read).await?;
                    let tables = split::said(&uses.tables);
                    let plan = parts::plan(relation.clone(), names.clone(), declared, &self.template)?;
                    tried = true;
                    let read = on.lock().await.as_mut().ok_or_else(over)?.read(plan).await;
                    match read.map_err(|error| of_provider(catalog, &tables, error)) {
                        Ok(rows) => return Ok(named_rows(catalog, &tables, rows)),
                        // Its names are all supported, and not how they are put together.
                        Err(error) if error.kind == ErrorKind::NotImplemented => refused = Some(error),
                        Err(error) => return Err(error),
                    }
                }
                Err(error) => refused = Some(error),
            }
        }
        let split = self.split(relation, names, declared, refused.is_some()).await;
        match (split, refused) {
            // Its transaction may have ended with what it refused.
            (Err(_), Some(refused)) if tried => Err(refused),
            (rows, _) => rows,
        }
    }

    /// `whole`: whether it is known that no provider runs all of it.
    async fn split(
        &mut self,
        mut relation: Rel,
        names: Vec<String>,
        declared: &[Declared],
        whole: bool,
    ) -> Result<Rows, Error> {
        let mut grants = Grants::default();
        // What is said of a plan whose one provider runs no part of it is said of that provider.
        let uses = plan::walk_relation(&mut relation, declared, |_| {})?;
        let mut catalogs: Vec<String> = uses.tables.iter().map(|names| names[0].clone()).collect();
        catalogs.dedup();
        let who = match &catalogs[..] {
            [catalog] => catalog.clone(),
            _ => "n6k-fusion".to_owned(),
        };
        let who = who.as_str();
        let of = self.of.clone();
        let mut answers = HashMap::new();
        for name in &catalogs {
            if let Some(provider) = of.named(name).filter(|_| !answers.contains_key(name)) {
                answers.insert(name.clone(), Answers::of(&*provider, &uses).await?);
            }
        }
        let mut splitter = Splitter { of: &of, declared, answers, tables: HashMap::new(), parts: Vec::new() };
        if whole && read_of(&relation).is_some() {
            return Err(Error::not_implemented("n6k-fusion cannot split a read of one table"));
        }
        // A filter of several conditions is tried again as a part, whose conditions are then tried one by one.
        let whole = whole && splitter.trials(&relation).is_empty();
        splitter.split(&mut relation, !whole)?;
        self.check_left(&mut relation, declared, who).await?;
        let mut readings = Vec::new();
        let mut at = 0;
        while at < splitter.parts.len() {
            let part = splitter.parts[at].as_ref().expect("cut only once it has been tried");
            let provider = of.named(&part.provider).ok_or_else(over)?;
            let on = self.transaction(&part.provider, provider, false).await?;
            let columns: Vec<String> = part.columns.iter().map(|column| column.name.clone()).collect();
            let plan = parts::plan(part.relation.clone(), columns.clone(), declared, &self.template)?;
            let read = on.lock().await.as_mut().ok_or_else(over)?.read(plan.clone()).await;
            match read {
                Ok(rows) => {
                    grants.show(PARTS, &at.to_string());
                    readings.push(Reading {
                        schema: PARTS.to_owned(),
                        name: at.to_string(),
                        columns: part.columns.clone(),
                        provider: part.provider.clone(),
                        tables: part.tables.clone(),
                        on,
                        asked: Box::new(plan),
                        first: Mutex::new(Some(rows)),
                    });
                }
                Err(error) => {
                    let error = of_provider(&part.provider, &part.tables, error);
                    if error.kind != ErrorKind::NotImplemented {
                        return Err(error);
                    }
                    let mut runs = Vec::new();
                    for trial in splitter.trials(&part.relation) {
                        let trial = parts::plan(trial, columns.clone(), declared, &self.template)?;
                        runs.push(on.lock().await.as_mut().ok_or_else(over)?.read(trial).await.is_ok());
                    }
                    let runs = (!runs.is_empty()).then_some(&runs[..]);
                    if !splitter.split_part(at, &mut relation, runs)? {
                        return Err(error);
                    }
                    self.check_left(&mut relation, declared, who).await?;
                }
            }
            at += 1;
        }
        let left = parts::plan(relation, names, declared, &self.template)?;
        n6k_fusion_scan::run(left, Arc::new(Readings(readings)), grants, Arc::default()).await
    }

    /// An error if what is left of a plan does not run here.
    async fn check_left(&self, relation: &mut Rel, declared: &[Declared], who: &str) -> Result<(), Error> {
        let uses = plan::walk_relation(relation, declared, |_| {})?;
        match Answers::here(&uses)?.missing(&uses)? {
            Some(missing) => {
                let name = missing.strip_prefix("the function ");
                let asked =
                    Supports { functions: name.map(str::to_owned).into_iter().collect(), ..Supports::default() };
                let mut only = None;
                for (of, provider) in self.of.providers().iter() {
                    if only.is_none() && provider.supports(&asked).await.functions == [true] {
                        only = Some(of.clone());
                    }
                }
                Err(Error::not_implemented(match (name, only) {
                    (Some(name), Some(only)) => format!("{name} runs only in {only}, and this query needs it outside"),
                    _ => format!("{who} does not serve {missing}"),
                }))
            }
            None => Ok(()),
        }
    }

    /// What `relation` gives a write to what is served as `name`: a plan that runs whole, or else rows read here.
    async fn source(
        &mut self,
        name: &str,
        provider: &Arc<dyn Provider>,
        (mut relation, width): (Box<Rel>, usize),
        declared: &[Declared],
    ) -> Result<Source, Error> {
        let admitted = self.admit(&mut relation, declared)?;
        let here = admitted.uses.tables.iter().all(|names| names[0] == name);
        if here && check(name, &**provider, &admitted.uses).await.is_ok() {
            plan::walk_relation(&mut relation, declared, unqualify)?;
            return Ok(Source::Plan(relation));
        }
        let names = (0..width).map(|i| format!("c{i}")).collect();
        let of_own = admitted.uses.tables.iter().any(|names| names[0] == name);
        let rows = self.rows(*relation, names, declared, admitted).await?;
        if !of_own {
            return Ok(Source::Rows(rows));
        }
        // The provider would wait for them while it writes. Each counts until the provider takes it.
        let (mut held, mut kept) = (VecDeque::new(), RowReservation::default());
        let mut batches = rows.batches;
        while let Some(batch) = batches.try_next().await? {
            kept.add(&batch)?;
            held.push_back(batch);
        }
        let given = futures::stream::try_unfold((held, kept), |(mut held, mut kept)| async move {
            let Some(batch) = held.pop_front() else { return Ok(None) };
            kept.recount(&held)?;
            Ok(Some((batch, (held, kept))))
        });
        Ok(Source::Rows(Rows { schema: rows.schema, batches: given.boxed() }))
    }

    /// The catalog a client may make `write` to.
    fn written_catalog(&self, write: &mut Write) -> Result<Option<String>, Error> {
        Ok(write.catalog.take())
    }
}

async fn end(on: &Shared) {
    let begun = on.lock().await.take();
    if let Some(begun) = begun {
        begun.rollback().await;
    }
}

fn again(name: &str) -> Error {
    let why = format!("{name:?} does not support transactions: COMMIT before using it again");
    Error::new(ErrorKind::Transaction, why)
}

/// `rows`, whose errors say they are of what is served as `name`.
fn named_rows(name: &str, tables: &[String], rows: Rows) -> Rows {
    let (name, tables) = (name.to_owned(), tables.to_vec());
    let batches = rows.batches.map(move |batch| batch.map_err(|error| of_provider(&name, &tables, error)));
    Rows { schema: rows.schema, batches: batches.boxed() }
}

/// The one relation of `plan`, and what its columns are called.
fn root(mut plan: proto::Plan) -> Result<(Rel, Vec<String>, Vec<Declared>, proto::Plan), Error> {
    let mut relations = std::mem::take(&mut plan.relations).into_iter().filter_map(|relation| relation.rel_type);
    let (relation, names) = match (relations.next(), relations.next()) {
        (Some(plan_rel::RelType::Root(root)), None) => (root.input, root.names),
        (Some(plan_rel::RelType::Rel(relation)), None) => (Some(relation), Vec::new()),
        _ => return Err(Error::invalid("a plan to read has one relation")),
    };
    let declared = std::mem::take(&mut plan.extensions);
    Ok((relation.ok_or_else(|| Error::invalid("a plan without a relation"))?, names, declared, plan))
}

#[async_trait]
impl Transaction for Begun {
    async fn read(&mut self, plan: proto::Plan) -> Result<Rows, Error> {
        let (mut relation, names, declared, template) = root(plan)?;
        self.template = template;
        let admitted = self.admit(&mut relation, &declared)?;
        self.rows(relation, names, &declared, admitted).await
    }

    async fn write(&mut self, mut change: Change) -> Result<Written, Error> {
        let uses = plan::walk_write(&mut change.write, &change.declared)?;
        self.template = proto::Plan::default();
        let catalog = self.written_catalog(&mut change.write)?;
        let provider = catalog.as_ref().filter(|name| !self.of.is_lent(name)).and_then(|name| self.of.named(name));
        let (name, provider) = catalog
            .clone()
            .zip(provider)
            .ok_or_else(|| Error::refused(format!("a write to the catalog {:?}", catalog.unwrap_or_default())))?;
        check(&name, &*provider, &uses).await?;
        if let Some(Source::Plan(relation)) = change.source.take_if(|source| matches!(source, Source::Plan(_))) {
            let relation = (relation, change.write.source_width);
            change.source = Some(self.source(&name, &provider, relation, &change.declared).await?);
        }
        let commits = provider.commits();
        let on = self.transaction(&name, provider, false).await?;
        if !change.continues {
            self.claim(&name, commits)?;
        }
        let tables = [format!("{}.{}", change.write.schema, change.write.table)];
        let mut on = on.lock().await;
        let written = on.as_mut().ok_or_else(over)?.write(change).await;
        match written.map_err(|error| of_provider(&name, &tables, error))? {
            Written::Rows(rows) => Ok(Written::Rows(named_rows(&name, &tables, rows))),
            count => Ok(count),
        }
    }

    /// Of the first of its providers that has it.
    async fn call(&mut self, schema: &str, name: &str, args: Vec<(String, rmpv::Value)>) -> Result<Rows, Error> {
        let refused = || Error::refused(format!("the function {schema}.{name}"));
        let has = |(_, provider): &&crate::Named| {
            provider.rpcs().iter().any(|rpc| (&*rpc.schema, &*rpc.name) == (schema, name))
        };
        let found = self.of.providers().iter().find(has).cloned();
        let (catalog, provider) = found.ok_or_else(refused)?;
        let on = self.transaction(&catalog, provider, self.single_read).await?;
        let mut on = on.lock().await;
        let rows = on.as_mut().ok_or_else(over)?.call(schema, name, args).await;
        rows.map(|rows| named_rows(&catalog, &[], rows)).map_err(|error| of_provider(&catalog, &[], error))
    }

    /// What was only read first: should that fail, nothing has been written.
    async fn commit(self: Box<Self>) -> Result<(), Error> {
        let Self { mut open, written, .. } = *self;
        let writer = written.and_then(|(name, _)| open.remove_entry(&name));
        let commit = async |name: &str, opened: Opened| {
            let begun = opened.on.lock().await.take();
            match begun {
                Some(begun) => begun.commit().await.map_err(|error| of_provider(name, &[], error)),
                None => Ok(()),
            }
        };
        let mut done = Ok(());
        for (name, opened) in open {
            done = done.and(commit(&name, opened).await);
        }
        let Some((name, writer)) = writer else { return done };
        if done.is_err() {
            end(&writer.on).await;
            return done;
        }
        commit(&name, writer).await
    }

    async fn rollback(self: Box<Self>) {
        for opened in self.open.into_values() {
            end(&opened.on).await;
        }
    }
}
