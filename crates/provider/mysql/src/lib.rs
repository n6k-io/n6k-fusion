//! The databases of a MySQL server, each served as a schema. Only read, for now.

mod sql;
mod transaction;
mod types;

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use arrow::datatypes::{Field, Schema};
use async_trait::async_trait;
use mysql_async::prelude::Queryable;
use mysql_async::{Opts, OptsBuilder, Pool, Value};
use n6k_fusion_common::grants::{self, VERBS};
use n6k_fusion_common::net::BlockNetworks;
use n6k_fusion_common::types::{Type, UNSUPPORTED_NAME};
use n6k_fusion_protocol::plan::RELATIONS;
use n6k_fusion_protocol::provider::{
    self, Change, Commits, Context, Error, ErrorKind, GrantSpec, Problems, Provider, Rows, RpcSignature, Supported,
    Supports, Table, Unbound, Unservable, VerbSpec, Written,
};
use n6k_fusion_protocol::substrait::proto::Plan;
use n6k_fusion_sql::{Dialect, Filter, Granted, Granting, Grants, Param, ROW, quoted};

use crate::sql::{My, Params};
use crate::transaction::{Transaction, my_error, stream};
use crate::types::{Described, Tables, describe, served};

/// Run on each connection, and again each time the pool resets one.
const SETUP: &str = "SET NAMES utf8mb4, time_zone = '+00:00', \
                     sql_mode = CONCAT(@@sql_mode, ',ANSI_QUOTES,NO_BACKSLASH_ESCAPES')";

/// As they were when it was opened.
struct Listed {
    /// `(database, table)`; `None` for all the user may see.
    asked: Option<Vec<(String, String)>>,
    tables: Vec<Table>,
    described: Arc<Tables>,
}

pub struct MySqlProvider {
    pool: Pool,
    listed: Arc<Listed>,
    given: Arc<RwLock<Arc<Grants>>>,
    context: Arc<Context>,
}

/// The values of a statement's `$name`s, from `context`, each of its own type.
fn values(params: Params, context: &Context) -> Result<Vec<Value>, Error> {
    let value = |param: Param<std::convert::Infallible>| match param {
        Param::Named(name) => {
            let value = match context.get(&name) {
                Some(rmpv::Value::Nil) => Some(Value::NULL),
                Some(rmpv::Value::Boolean(is)) => Some(Value::Int(i64::from(*is))),
                Some(rmpv::Value::Integer(number)) => {
                    number.as_i64().map(Value::Int).or_else(|| number.as_u64().map(Value::UInt))
                }
                Some(rmpv::Value::F32(number)) => Some(Value::Double(f64::from(*number))),
                Some(rmpv::Value::F64(number)) => Some(Value::Double(*number)),
                Some(rmpv::Value::String(text)) => text.as_str().map(|text| Value::Bytes(text.as_bytes().to_vec())),
                _ => None,
            };
            value.ok_or_else(|| Error::new(ErrorKind::Permission, format!("a grant {}", grants::needs(&name))))
        }
        Param::Given(never) => match never {},
    };
    params.into_inner().into_iter().map(value).collect()
}

impl MySqlProvider {
    /// Connects to the server at `url`, and opens `tables` (`(database, table)`) or all the user may see. Outside
    /// `block`, at the addresses its host resolves to now: later connections do not resolve it again. Nothing of it is
    /// granted yet.
    pub async fn connect(
        url: &str,
        tables: Option<Vec<(String, String)>>,
        block: &BlockNetworks,
    ) -> Result<Self, String> {
        let opts = Opts::from_url(url).map_err(|_| "its URL is not one MySQL takes".to_owned())?;
        let mut builder = OptsBuilder::from_opts(opts.clone()).setup(vec![SETUP]);
        if !block.is_empty() {
            let found = block.resolve(opts.ip_or_hostname(), opts.tcp_port()).await?;
            builder = builder.resolved_ips(Some(found.iter().map(|addr| addr.ip()).collect::<Vec<_>>()));
        }
        let pool = Pool::new(builder);
        let is_all = tables.is_none();
        let (listed, missing) = Self::list(&pool, tables).await.map_err(|e| e.to_string())?;
        if is_all && listed.tables.is_empty() {
            return Err("the user may read no table of it".to_owned());
        }
        if let Some((name, why)) = missing.into_iter().next() {
            return Err(format!("{name}: {why}"));
        }
        Ok(Self { pool, listed: Arc::new(listed), given: Arc::default(), context: Arc::default() })
    }

    async fn list(pool: &Pool, asked: Option<Vec<(String, String)>>) -> Result<(Listed, Problems), Error> {
        let found = describe(&mut pool.get_conn().await.map_err(my_error)?).await.map_err(my_error)?;
        let mut described = Tables::new();
        let mut tables = Vec::new();
        for Described { schema, name, columns, primary_key, unique_keys } in found {
            let key = (schema.clone(), name.clone());
            if asked.as_ref().is_some_and(|asked| !asked.contains(&key)) {
                continue;
            }
            let why = "n6k-fusion only reads MySQL".to_owned();
            tables.push(Table {
                catalog: None,
                schema,
                name,
                columns: Arc::clone(served(&columns).arrow()),
                primary_keys: primary_key,
                unique_keys,
                row_ids: false,
                verbs: vec!["select".to_owned()],
                reading_can_fail: false,
                refused: VERBS[1..].iter().map(|verb| ((*verb).to_owned(), why.clone())).collect(),
            });
            described.insert(key, n6k_fusion_sql::Table { columns, row_ids: false });
        }
        let missing = asked.iter().flatten().filter(|table| !described.contains_key(*table));
        let missing =
            missing.map(|(s, t)| (format!("{s}.{t}"), "no such table, or the user may not see it".to_owned()));
        let missing = missing.collect();
        Ok((Listed { asked, tables, described: Arc::new(described) }, missing))
    }

    fn grants(&self) -> Arc<Grants> {
        Arc::clone(&self.given.read().expect("grants lock poisoned"))
    }

    /// Whether MySQL takes each filter of `specs` for a condition over each table it is of.
    async fn tried(
        &self,
        specs: &[GrantSpec],
    ) -> Result<HashMap<(String, String, String), Result<Filter, String>>, Error> {
        let mut tried = HashMap::new();
        let mut conn = None;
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
                    let filter = match Filter::read::<My>(text) {
                        Ok(filter) => {
                            if conn.is_none() {
                                conn = Some(self.pool.get_conn().await.map_err(my_error)?);
                            }
                            let conn = conn.as_mut().expect("just connected");
                            let trial = filter.write::<My, std::convert::Infallible>(&mut Params::default());
                            let (schema, name) = (quoted(&table.schema), quoted(&table.name));
                            let trial = format!("SELECT 1 FROM {schema}.{name} AS {ROW} WHERE {trial}");
                            match conn.prep(trial).await {
                                Ok(statement) => {
                                    conn.close(statement).await.map_err(my_error)?;
                                    Ok(filter)
                                }
                                Err(error @ mysql_async::Error::Server(_)) => Err(my_error(error).message),
                                Err(error) => return Err(my_error(error)),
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

    fn with(&self, listed: Arc<Listed>, context: Arc<Context>) -> Self {
        Self { pool: self.pool.clone(), listed, given: Arc::clone(&self.given), context }
    }
}

/// By Substrait's name: whether MySQL computes it of any arguments there are.
fn computes(name: &str) -> bool {
    use n6k_fusion_common::functions::{self, Args};
    let bare = name.split_once(':').map_or(name, |(bare, _)| bare);
    let called = |function: &&functions::Function| functions::substrait_name(function).eq_ignore_ascii_case(bare);
    let mut listed = functions::functions().iter().filter(called).peekable();
    if sql::has_own(bare) {
        return true;
    }
    if listed.peek().is_none() {
        return functions::has_substrait(name) && bare != "like";
    }
    listed.any(|function| {
        let each = match &function.args {
            Args::Of(each) => each.clone(),
            Args::AnyOne => return true,
        };
        each.iter().any(|types| {
            let args = vec!["NULL".to_owned(); types.len()];
            function.datafusion == "~~"
                || My::call(function.datafusion, types, &args).is_some()
                || My::over_rows(function.datafusion, types, &args).is_some()
        })
    })
}

#[async_trait]
impl Provider for MySqlProvider {
    fn tables(&self) -> Vec<Table> {
        self.grants().shown(self.listed.tables.clone())
    }

    fn unservable(&self) -> Vec<Unservable> {
        self.grants().unservable()
    }

    async fn set_grants(&self, specs: Vec<GrantSpec>) -> Result<Problems, Error> {
        let before = self.tables();
        let tried = self.tried(&specs).await?;
        let reads = |table: &Table, spec: &VerbSpec| {
            let read = |text: &Option<String>| {
                let Some(text) = text else { return Ok(None) };
                match tried.get(&(table.schema.clone(), table.name.clone(), text.clone())) {
                    Some(Ok(filter)) => Ok(Some(filter.clone())),
                    Some(Err(why)) => Err(format!("filter {text:?}: {why}")),
                    None => Err(format!("filter {text:?}: it was not tried")),
                }
            };
            Ok(Granted { filter: read(&spec.filter)?, check: read(&spec.check)? })
        };
        let (grants, problems) = grants::Grants::new(&self.listed.tables, &[], &[], specs, &before, reads);
        *self.given.write().expect("grants lock poisoned") = Arc::new(grants);
        Ok(problems)
    }

    fn rpcs(&self) -> Vec<RpcSignature> {
        Vec::new()
    }

    async fn supports(&self, asked: &Supports) -> Supported {
        let has = |name: &String| {
            name == UNSUPPORTED_NAME
                || name.parse::<Type>().is_ok_and(|of| types::cast_as(&of).is_some() || types::has(&of))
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
        Ok(Some(Arc::new(self.with(Arc::clone(&self.listed), Arc::new(context.clone())))))
    }

    /// `None` if it is as it was.
    async fn reopened(&self) -> Result<Option<(Arc<dyn Provider>, Problems)>, Error> {
        let (now, problems) = Self::list(&self.pool, self.listed.asked.clone()).await?;
        let keys = |table: &Table| (table.primary_keys.clone(), table.unique_keys.clone());
        let same = now.described == self.listed.described
            && now.tables.iter().map(keys).eq(self.listed.tables.iter().map(keys));
        Ok((!same).then(|| (Arc::new(self.with(Arc::new(now), Arc::clone(&self.context))) as _, problems)))
    }

    async fn begin(&self, single_read: bool) -> Result<Box<dyn provider::Transaction>, Error> {
        Ok(Box::new(Begun {
            on: Arc::new(Transaction::new(&self.pool, single_read)),
            described: Arc::clone(&self.listed.described),
            given: Arc::clone(&self.given),
            context: Arc::clone(&self.context),
        }))
    }
}

struct Begun {
    on: Arc<Transaction>,
    described: Arc<Tables>,
    given: Arc<RwLock<Arc<Grants>>>,
    context: Arc<Context>,
}

#[async_trait]
impl provider::Transaction for Begun {
    async fn read(&mut self, plan: Plan) -> Result<Rows, Error> {
        let grants = Arc::clone(&self.given.read().expect("grants lock poisoned"));
        let query = Granting::<My> { tables: &self.described, grants: &grants }.query(&plan)?;
        let fields = query.columns.iter().map(|column| column.of.field(&column.name, true));
        let schema = Arc::new(Schema::new(fields.collect::<Vec<Field>>()));
        let values = values(query.params, &self.context)?;
        Ok(Rows { schema: Arc::clone(&schema), batches: stream(Arc::clone(&self.on), query.sql, values, schema) })
    }

    async fn write(&mut self, change: Change) -> Result<Written, Error> {
        Err(Error::refused(format!(
            "a write to {}.{}: n6k-fusion only reads MySQL",
            change.write.schema, change.write.table
        )))
    }

    async fn call(&mut self, schema: &str, name: &str, _: Vec<(String, rmpv::Value)>) -> Result<Rows, Error> {
        Err(Error::refused(format!("the function {schema}.{name}")))
    }

    async fn commit(self: Box<Self>) -> Result<(), Error> {
        self.on.commit().await
    }

    async fn rollback(self: Box<Self>) {}
}
