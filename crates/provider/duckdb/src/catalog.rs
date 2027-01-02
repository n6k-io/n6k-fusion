//! One catalog of a DuckDB database: DuckDB runs what is read of it, and what is written, in a transaction of its own
//! for each client's.

use std::sync::{Arc, RwLock};

use arrow::datatypes::{Field, Schema};
use async_trait::async_trait;
use futures::StreamExt;
use n6k_fusion_common::grants::{self, VERBS};
use n6k_fusion_common::types::{Type, UNSUPPORTED_NAME};
use n6k_fusion_protocol::limits::DatabaseLimits;
use n6k_fusion_protocol::plan::RELATIONS;
use n6k_fusion_protocol::provider::{
    self, Change, Commits, Context, Error, ErrorKind, GrantSpec, Problems, Provider, ROW_ID, Rows, RpcSignature,
    Supported, Supports, Table, Unbound, Unservable, Written,
};
use n6k_fusion_protocol::substrait::proto::Plan;
use n6k_fusion_sql::{Granting, Grants, Param, Tried, ensure_bound, fit, trials};

use crate::DuckDb;
use crate::sql::{Duck, Params};
use crate::transaction::{Transaction, duck_error, stream};
use crate::types::{Described, Tables, describe, served};

/// And as they were given.
#[derive(Default)]
struct Given {
    grants: Arc<Grants>,
}

pub struct DuckDbProvider {
    db: Arc<DuckDb>,
    catalog: String,
    tables: Vec<Table>,
    described: Arc<Tables>,
    given: Arc<RwLock<Given>>,
    context: Arc<Context>,
}

/// The values of a statement's `$name`s, from `context`.
pub fn values(params: Params, context: &Context) -> Result<Vec<duckdb::types::Value>, Error> {
    let value = |param: Param<std::convert::Infallible>| match param {
        Param::Named(name) => {
            use duckdb::types::Value;
            let value = match context.get(&name) {
                Some(rmpv::Value::Nil) => Some(Value::Null),
                Some(rmpv::Value::Boolean(is)) => Some(Value::Boolean(*is)),
                Some(rmpv::Value::Integer(number)) => {
                    number.as_i64().map(Value::BigInt).or_else(|| number.as_u64().map(Value::UBigInt))
                }
                Some(rmpv::Value::F32(number)) => Some(Value::Double(f64::from(*number))),
                Some(rmpv::Value::F64(number)) => Some(Value::Double(*number)),
                Some(rmpv::Value::String(text)) => text.as_str().map(|text| Value::Text(text.to_owned())),
                _ => None,
            };
            value.ok_or_else(|| grants::unmet(&name))
        }
        Param::Given(never) => match never {},
    };
    params.into_inner().into_iter().map(value).collect()
}

impl DuckDbProvider {
    /// `catalog` of `db`, or the one it opened with. Nothing of it is granted yet.
    pub async fn open(db: Arc<DuckDb>, catalog: Option<String>) -> Result<Self, String> {
        let found = Arc::clone(&db);
        let opened = tokio::task::spawn_blocking(move || {
            let catalog = match catalog {
                Some(catalog) => catalog,
                None => found.main_catalog()?,
            };
            let known = found.catalogs()?;
            if !known.contains(&catalog) {
                return Err(format!("it has no catalog {catalog:?}, only {}", known.join(", ")));
            }
            let connection = found.connection()?;
            describe(&connection, &catalog).map(|tables| (catalog, tables)).map_err(|e| e.to_string())
        });
        let (catalog, found) = opened.await.map_err(|e| e.to_string())??;
        if found.is_empty() {
            return Err(format!("{catalog} has no tables"));
        }
        let mut described = Tables::new();
        let mut tables = Vec::new();
        for Described { schema, name, columns, primary_key, unique_keys, is_table, comment, column_comments } in found {
            let served = served(&columns);
            let row_ids = is_table && !columns.iter().any(|c| c.name.eq_ignore_ascii_case(ROW_ID));
            let writes = is_table && !db.read_only;
            let why = if is_table { "it is opened read only" } else { "it is a view" };
            let refused = VERBS[1..].iter().filter(|_| !writes).map(|verb| ((*verb).to_owned(), why.to_owned()));
            tables.push(Table {
                catalog: None,
                schema: schema.clone(),
                name: name.clone(),
                columns: Arc::clone(served.arrow()),
                primary_keys: primary_key,
                unique_keys,
                row_ids,
                verbs: VERBS.iter().take(if writes { 4 } else { 1 }).map(|verb| (*verb).to_owned()).collect(),
                reading_can_fail: false,
                refused: refused.collect(),
                comment,
                column_comments,
            });
            described.insert((schema, name), n6k_fusion_sql::Table { columns, row_ids });
        }
        Ok(Self { db, catalog, tables, described: Arc::new(described), given: Arc::default(), context: Arc::default() })
    }

    fn grants(&self) -> Arc<Grants> {
        Arc::clone(&self.given.read().expect("grants lock poisoned").grants)
    }

    /// Whether DuckDB takes each filter of `specs` for a condition over each table it is of.
    async fn tried(&self, specs: &[GrantSpec]) -> Result<Tried, Error> {
        let (trials, mut tried) = trials::<Duck>(specs, &self.tables);
        if trials.is_empty() {
            return Ok(tried);
        }
        let (db, catalog) = (Arc::clone(&self.db), self.catalog.clone());
        let done = tokio::task::spawn_blocking(move || {
            let connection = db.connection_in(&catalog).map_err(|why| Error::new(ErrorKind::Other, why))?;
            for trial in trials {
                let said = connection.prepare(&trial.sql).map(drop).map_err(|e| duck_error(e).message);
                trial.end(said, &mut tried);
            }
            Ok(tried)
        });
        done.await.map_err(|e| Error::new(ErrorKind::Internal, e.to_string()))?
    }
}

#[async_trait]
impl Provider for DuckDbProvider {
    fn tables(&self) -> Vec<Table> {
        self.grants().shown(self.tables.clone())
    }

    fn unservable(&self) -> Vec<Unservable> {
        self.grants().unservable()
    }

    async fn set_grants(&self, specs: Vec<GrantSpec>) -> Result<Problems, Error> {
        let before = self.tables();
        let tried = self.tried(&specs).await?;
        let (grants, problems) = fit(&self.tables, &[], specs, &before, &tried);
        *self.given.write().expect("grants lock poisoned") = Given { grants: Arc::new(grants) };
        Ok(problems)
    }

    fn rpcs(&self) -> Vec<RpcSignature> {
        Vec::new()
    }

    async fn supports(&self, asked: &Supports) -> Supported {
        let has = |name: &String| name == UNSUPPORTED_NAME || name.parse::<Type>().is_ok();
        Supported {
            relations: asked.relations.iter().map(|name| RELATIONS.contains(&name.as_str())).collect(),
            functions: asked.functions.iter().map(|name| crate::sql::runs(name)).collect(),
            types: asked.types.iter().map(has).collect(),
        }
    }

    fn commits(&self) -> Commits {
        Commits::Transactions
    }

    fn limits(&self) -> Vec<Arc<DatabaseLimits>> {
        Vec::new()
    }

    fn bind(&self, context: &Context) -> Result<Option<Arc<dyn Provider>>, Unbound> {
        ensure_bound(&self.grants(), context)?;
        Ok(Some(Arc::new(Self {
            db: Arc::clone(&self.db),
            catalog: self.catalog.clone(),
            tables: self.tables.clone(),
            described: Arc::clone(&self.described),
            given: Arc::clone(&self.given),
            context: Arc::new(context.clone()),
        })))
    }

    async fn reopened(&self) -> Result<Option<(Arc<dyn Provider>, Problems)>, Error> {
        Ok(None)
    }

    async fn begin(&self, single_read: bool) -> Result<Box<dyn provider::Transaction>, Error> {
        Ok(Box::new(Begun {
            on: Arc::new(Transaction::new(&self.db, &self.catalog, single_read)),
            described: Arc::clone(&self.described),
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
        let query = Granting::<Duck> { tables: &self.described, grants: &grants }.query(&plan)?;
        let fields = query.columns.iter().map(|column| column.of.field(&column.name, true));
        let schema = Arc::new(Schema::new(fields.collect::<Vec<Field>>()));
        let values = values(query.params, &self.context)?;
        let as_served = n6k_fusion_common::types::Columns::of_table(&schema);
        let rows = stream(Arc::clone(&self.on), query.sql, values, as_served);
        Ok(Rows { schema, batches: rows.boxed() })
    }

    async fn write(&mut self, change: Change) -> Result<Written, Error> {
        let grants = Arc::clone(&self.given.read().expect("grants lock poisoned").grants);
        let granting = Granting::<Duck> { tables: &self.described, grants: &grants };
        crate::write::write(&granting, change, &self.on, &self.context).await
    }

    async fn call(&mut self, schema: &str, name: &str, _: Vec<(String, rmpv::Value)>) -> Result<Rows, Error> {
        Err(Error::refused(format!("the function {schema}.{name}")))
    }

    async fn commit(self: Box<Self>) -> Result<(), Error> {
        self.on.commit().await
    }

    async fn rollback(self: Box<Self>) {}
}
