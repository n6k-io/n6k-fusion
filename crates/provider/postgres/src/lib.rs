//! The tables of a Postgres database.

mod connector;
pub mod probe;
mod sql;
mod transaction;
mod types;
mod watch;
mod write;

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use arrow::datatypes::{Field, Schema};
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_common::functions;
use n6k_fusion_common::grants::{self, VERBS};
use n6k_fusion_common::net::BlockNetworks;
use n6k_fusion_common::outage::Outage;
use n6k_fusion_common::types::{Type, UNSUPPORTED_NAME};
use n6k_fusion_protocol::plan::RELATIONS;
use n6k_fusion_protocol::provider::{
    self, Change, Commits, Context, Error, GrantSpec, Problems, Provider, ROW_ID, Rows, RpcSignature, Supported,
    Supports, Table, Unbound, Unservable, VerbSpec, Written,
};
use n6k_fusion_protocol::substrait::proto::Plan;
use n6k_fusion_sql::{Dialect, Filter, Granted, Granting, Grants};

use crate::connector::{Connector, postgres_error};
use crate::sql::{Postgres, trial};
use crate::transaction::{Shape, Sql, Transaction, stream};
pub use crate::types::pg_type;
use crate::types::{Described, PRIVILEGES, Tables, describe};
pub use crate::watch::{CHANNEL, Changes, TRIGGER, WatchError};

/// As it was when it was opened.
struct Listed {
    /// `(schema, table)`; `None` for all the user may read.
    asked: Option<Vec<(String, String)>>,
    tables: Vec<Table>,
    described: Arc<Tables>,
    /// Those asked for that the user may no longer read.
    unservable: Vec<Unservable>,
}

/// And as they were given, for this as it is once it is opened again.
#[derive(Default)]
struct Given {
    grants: Arc<Grants>,
    specs: Vec<GrantSpec>,
}

pub struct PostgresProvider {
    connector: Arc<Connector>,
    listed: Arc<Listed>,
    /// Of those bound to a connection too.
    given: Arc<RwLock<Given>>,
    context: Arc<Context>,
}

impl PostgresProvider {
    /// Connects, and opens `tables` (`(schema, table)`) or all the user may read; `params` are `Connector`'s. Nothing of
    /// them is granted yet.
    pub async fn connect(
        params: HashMap<String, String>,
        tables: Option<Vec<(String, String)>>,
        block: &BlockNetworks,
    ) -> Result<Self, String> {
        let connector = Arc::new(Connector::connect(params, block).await.map_err(|e| e.to_string())?);
        let is_all = tables.is_none();
        let (listed, missing) = Listed::open(&connector, tables).await.map_err(|e| e.to_string())?;
        if is_all && listed.tables.is_empty() {
            return Err("the user may read no table of it".to_owned());
        }
        if let Some(of) = listed.unservable.first() {
            return Err(format!("{}.{}: {}", of.schema, of.name, of.why));
        }
        if let Some((name, why)) = missing.into_iter().next() {
            return Err(format!("{name}: {why}"));
        }
        Ok(Self { connector, listed: Arc::new(listed), given: Arc::default(), context: Arc::default() })
    }

    /// It as it is now, as `reopened` gives it; `None` if it is as it was.
    pub async fn refreshed(&self) -> Result<Option<(Self, Problems)>, Error> {
        let (listed, mut problems) = Listed::open(&self.connector, self.listed.asked.clone()).await?;
        if listed.is_as(&self.listed) {
            return Ok(None);
        }
        let connector = Arc::clone(&self.connector);
        let now =
            Self { connector, listed: Arc::new(listed), given: Arc::default(), context: Arc::clone(&self.context) };
        let specs = self.given.read().expect("grants lock poisoned").specs.clone();
        for problem in now.fit(specs, &self.tables()).await? {
            if !problems.iter().any(|(name, _)| *name == problem.0) {
                problems.push(problem);
            }
        }
        Ok(Some((now, problems)))
    }

    pub fn outage(&self) -> Arc<Outage> {
        Arc::clone(&self.connector.outage)
    }

    pub async fn changes(&self) -> Result<Changes, WatchError> {
        Changes::of(Arc::clone(&self.connector)).await
    }

    fn grants(&self) -> Arc<Grants> {
        Arc::clone(&self.given.read().expect("grants lock poisoned").grants)
    }

    /// Whether Postgres takes each filter of `specs` for a condition over each table it is of.
    async fn tried(
        &self,
        specs: &[GrantSpec],
    ) -> Result<HashMap<(String, String, String), Result<Filter, String>>, Error> {
        let mut tried = HashMap::new();
        let mut client = None;
        for GrantSpec { on, verbs } in specs {
            let texts: Vec<&String> = verbs.iter().flat_map(|spec| [&spec.filter, &spec.check]).flatten().collect();
            for table in &self.listed.tables {
                if on.as_ref().is_some_and(|(schema, name)| (schema, name) != (&table.schema, &table.name)) {
                    continue;
                }
                for text in &texts {
                    let key = (table.schema.clone(), table.name.clone(), (*text).clone());
                    if tried.contains_key(&key) {
                        continue;
                    }
                    let filter = match Filter::read::<Postgres>(text) {
                        Ok(filter) => {
                            if client.is_none() {
                                client = Some(self.connector.connect_pooled().await?);
                            }
                            let client = client.as_ref().expect("just connected");
                            match client.prepare(&trial(&table.schema, &table.name, &filter)).await {
                                Ok(_) => Ok(filter),
                                Err(error) if error.as_db_error().is_some() => Err(postgres_error(error).message),
                                Err(error) => return Err(postgres_error(error)),
                            }
                        }
                        Err(why) => Err(why),
                    };
                    tried.insert(key, filter);
                }
            }
        }
        Ok(tried)
    }

    /// Its grants, over what is listed now; `before` is what clients knew.
    async fn fit(&self, specs: Vec<GrantSpec>, before: &[Table]) -> Result<Problems, Error> {
        let tried = self.tried(&specs).await?;
        let reads = |table: &Table, spec: &VerbSpec| {
            let read = |text: &Option<String>| {
                let Some(text) = text else { return Ok(None) };
                let key = (table.schema.clone(), table.name.clone(), text.clone());
                match tried.get(&key) {
                    Some(Ok(filter)) => Ok(Some(filter.clone())),
                    Some(Err(why)) => Err(format!("filter {text:?}: {why}")),
                    None => Err(format!("filter {text:?}: it was not tried")),
                }
            };
            Ok(Granted { filter: read(&spec.filter)?, check: read(&spec.check)? })
        };
        let Listed { tables, unservable, .. } = &*self.listed;
        let (grants, problems) = grants::Grants::new(tables, &[], unservable, specs.clone(), before, reads);
        *self.given.write().expect("grants lock poisoned") = Given { grants: Arc::new(grants), specs };
        Ok(problems)
    }
}

impl Listed {
    async fn open(connector: &Arc<Connector>, asked: Option<Vec<(String, String)>>) -> Result<(Self, Problems), Error> {
        let found = {
            let client = connector.connect_pooled().await?;
            describe(&client, asked.as_deref()).await.map_err(postgres_error)?
        };
        let mut described = Tables::new();
        let (mut tables, mut unservable) = (Vec::new(), Vec::new());
        for Described { schema, name, columns, primary_key, unique_keys, row_ids, allowed } in found {
            let refused = PRIVILEGES.into_iter().zip(allowed).filter(|(_, is)| !is);
            let refused = refused
                .map(|(verb, _)| (verb.to_owned(), format!("the user has no {} privilege on it", verb.to_uppercase())));
            let refused: Vec<(String, String)> = refused.collect();
            if refused.iter().any(|(verb, _)| verb == "select") {
                let why = "the user has no SELECT privilege on it".to_owned();
                let told = "it may no longer be read".to_owned();
                let (schema, name) = (schema.clone(), name.clone());
                unservable.push(Unservable { schema, name, is_rpc: false, why, told });
            }
            let reading_can_fail = columns.iter().any(|column| column.narrows);
            let served = types::served(&columns);
            let row_ids = row_ids && !served.iter().any(|c| c.name.eq_ignore_ascii_case(ROW_ID));
            described.insert((schema.clone(), name.clone()), n6k_fusion_sql::Table { columns, row_ids });
            let verbs = VERBS.iter().filter(|verb| !refused.iter().any(|(of, _)| of == **verb));
            tables.push(Table {
                catalog: None,
                schema,
                name,
                columns: Arc::clone(served.arrow()),
                primary_keys: primary_key,
                unique_keys,
                row_ids,
                verbs: verbs.map(|verb| (*verb).to_owned()).collect(),
                reading_can_fail,
                refused,
            });
        }
        let missing = asked.iter().flatten().filter(|table| !described.contains_key(*table));
        let missing = missing.map(|(s, t)| (format!("{s}.{t}"), "no such table, or it has no columns".to_owned()));
        let missing = missing.collect();
        Ok((Self { asked, tables, described: Arc::new(described), unservable }, missing))
    }

    fn is_as(&self, before: &Self) -> bool {
        let of = |table: &Table| {
            (table.primary_keys.clone(), table.unique_keys.clone(), table.row_ids, table.refused.clone())
        };
        self.described == before.described
            && self.tables.iter().map(of).eq(before.tables.iter().map(of))
            && self.unservable == before.unservable
    }
}

/// By Substrait's name: whether Postgres computes it of any arguments there are.
fn computes(name: &str) -> bool {
    let bare = name.split_once(':').map_or(name, |(bare, _)| bare);
    let called = |function: &&functions::Function| functions::substrait_name(function).eq_ignore_ascii_case(bare);
    let mut listed = functions::functions().iter().filter(called).peekable();
    if sql::has_own(bare) {
        return true;
    }
    if listed.peek().is_none() {
        return functions::has_substrait(name);
    }
    listed.any(|function| {
        let each = match &function.args {
            functions::Args::Of(each) => each.clone(),
            functions::Args::AnyOne => return true,
        };
        each.iter().any(|types| {
            let args = vec!["NULL".to_owned(); types.len()];
            function.datafusion == "~~"
                || Postgres::call(function.datafusion, types, &args).is_some()
                || Postgres::over_rows(function.datafusion, types, &args).is_some()
        })
    })
}

#[async_trait]
impl Provider for PostgresProvider {
    fn tables(&self) -> Vec<Table> {
        self.grants().shown(self.listed.tables.clone())
    }

    fn unservable(&self) -> Vec<Unservable> {
        self.grants().unservable()
    }

    async fn set_grants(&self, grants: Vec<GrantSpec>) -> Result<Problems, Error> {
        let before = self.tables();
        self.fit(grants, &before).await
    }

    fn rpcs(&self) -> Vec<RpcSignature> {
        Vec::new()
    }

    async fn supports(&self, asked: &Supports) -> Supported {
        let has = |name: &String| {
            name == UNSUPPORTED_NAME || name.parse::<Type>().is_ok_and(|of| types::sendable(&of).is_some())
        };
        Supported {
            relations: asked.relations.iter().map(|name| RELATIONS.contains(&name.as_str())).collect(),
            functions: asked.functions.iter().map(|name| computes(name)).collect(),
            types: asked.types.iter().map(has).collect(),
        }
    }

    fn commits(&self) -> Commits {
        Commits::Transactions
    }

    fn bind(&self, context: &Context) -> Result<Option<Arc<dyn Provider>>, Unbound> {
        self.grants().each(|of, granted: &Granted| {
            let names = [&granted.filter, &granted.check].into_iter().flatten().flat_map(Filter::names);
            for name in names {
                if grants::text_of(context, name).is_none() {
                    let told = format!("{of} {}", grants::needs(name));
                    return Err(Unbound { told, logged: format!("{of} {}", grants::lacks(name)) });
                }
            }
            Ok(())
        })?;
        Ok(Some(Arc::new(Self {
            connector: Arc::clone(&self.connector),
            listed: Arc::clone(&self.listed),
            given: Arc::clone(&self.given),
            context: Arc::new(context.clone()),
        })))
    }

    async fn reopened(&self) -> Result<Option<(Arc<dyn Provider>, Problems)>, Error> {
        Ok(self.refreshed().await?.map(|(now, problems)| (Arc::new(now) as _, problems)))
    }

    async fn begin(&self, single_read: bool) -> Result<Box<dyn provider::Transaction>, Error> {
        Ok(Box::new(Begun {
            on: Arc::new(Transaction::new(&self.connector, single_read)),
            described: Arc::clone(&self.listed.described),
            given: Arc::clone(&self.given),
            context: Arc::clone(&self.context),
        }))
    }
}

struct Begun {
    on: Arc<Transaction>,
    described: Arc<Tables>,
    given: Arc<RwLock<Given>>,
    context: Arc<Context>,
}

#[async_trait]
impl provider::Transaction for Begun {
    async fn read(&mut self, plan: Plan) -> Result<Rows, Error> {
        let grants = Arc::clone(&self.given.read().expect("grants lock poisoned").grants);
        let query = Granting::<Postgres> { tables: &self.described, grants: &grants }.query(&plan)?;
        let fields = query.columns.iter().map(|column| column.of.field(&column.name, true));
        let schema = Arc::new(Schema::new(fields.collect::<Vec<Field>>()));
        let said = query.sql.clone();
        let sql = Sql::new(query.sql, query.params, &self.context)?;
        let shape = Shape { schema: Arc::clone(&schema), tables: Arc::clone(&self.described) };
        let rows = stream(Arc::clone(&self.on), sql, shape).inspect_err(move |error| {
            log::info!(target: "n6k_fusion", "a read from Postgres failed: {error}; its SQL: {said}");
        });
        Ok(Rows { schema, batches: rows.boxed() })
    }

    async fn write(&mut self, change: Change) -> Result<Written, Error> {
        let grants = Arc::clone(&self.given.read().expect("grants lock poisoned").grants);
        let granting = Granting::<Postgres> { tables: &self.described, grants: &grants };
        write::write(&granting, change, &self.on, &self.context).await
    }

    async fn call(&mut self, schema: &str, name: &str, _: Vec<(String, rmpv::Value)>) -> Result<Rows, Error> {
        Err(Error::refused(format!("the function {schema}.{name}")))
    }

    async fn commit(self: Box<Self>) -> Result<(), Error> {
        self.on.commit().await
    }

    /// Its connection closes once its reads are let go of, and Postgres rolls back.
    async fn rollback(self: Box<Self>) {}
}
