//! A catalog of a Databricks workspace, run by one of its warehouses. Only read, for now.

mod auth;
mod client;
pub mod probe;
mod sql;
mod types;

use std::convert::Infallible;
use std::sync::{Arc, RwLock};

use arrow::array::{Array, AsArray};
use arrow::datatypes::{DataType, Field, Schema};
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_common::grants::{self, VERBS};
use n6k_fusion_common::types::{Type, UNSUPPORTED_NAME};
use n6k_fusion_protocol::limits::DatabaseLimits;
use n6k_fusion_protocol::plan::RELATIONS;
use n6k_fusion_protocol::provider::{
    self, Change, Commits, Context, Error, GrantSpec, Problems, Provider, Rows, RpcSignature, Supported, Supports,
    Table, Unbound, Unservable, Written,
};
use n6k_fusion_protocol::substrait::proto::Plan;
use n6k_fusion_sql::{Dialect, Granting, Grants, Param, Tried, ensure_bound, fit, trials};
use serde_json::{Value, json};

pub use crate::auth::Auth;
use crate::client::Fault;
pub use crate::client::{Settings, Workspace};
use crate::sql::{Databricks, Params, parameter_name};
use crate::types::{COLUMNS, Described, TABLES, Tables, described, served};

/// How many statements that describe a catalog, or try its grants, run at once.
const AT_ONCE: usize = 8;

/// As they were when it was opened.
struct Listed {
    tables: Vec<Table>,
    unservable: Vec<Unservable>,
    described: Arc<Tables>,
}

pub struct DatabricksProvider {
    workspace: Arc<Workspace>,
    catalog: Arc<str>,
    listed: Arc<Listed>,
    given: Arc<RwLock<Arc<Grants>>>,
    context: Arc<Context>,
}

/// The values of a statement's `$name`s, from `context`, each of its own type.
fn values(params: Params, context: &Context) -> Result<Vec<Value>, Error> {
    let value = |param: Param<Infallible>| match param {
        Param::Named(name) => {
            let value = match context.get(&name) {
                Some(rmpv::Value::Nil) => Some(("VOID", None)),
                Some(rmpv::Value::Boolean(is)) => Some(("BOOLEAN", Some(is.to_string()))),
                Some(rmpv::Value::Integer(number)) if number.is_i64() => Some(("BIGINT", Some(number.to_string()))),
                Some(rmpv::Value::Integer(number)) => Some(("DECIMAL(20,0)", Some(number.to_string()))),
                Some(rmpv::Value::F32(number)) => Some(("DOUBLE", Some(f64::from(*number).to_string()))),
                Some(rmpv::Value::F64(number)) => Some(("DOUBLE", Some(number.to_string()))),
                Some(rmpv::Value::String(text)) => text.as_str().map(|text| ("STRING", Some(text.to_owned()))),
                _ => None,
            };
            value.ok_or_else(|| grants::unmet(&name))
        }
        Param::Given(never) => match never {},
    };
    let values = params.into_inner().into_iter().map(value).collect::<Result<Vec<_>, _>>()?;
    let named = values.into_iter().zip(1..);
    Ok(named.map(|((of, value), n)| json!({ "name": parameter_name(n), "type": of, "value": value })).collect())
}

/// By Substrait's name: whether Databricks computes it of any arguments there are.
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
            Databricks::call(function.datafusion, types, &args).is_some()
                || Databricks::over_rows(function.datafusion, types, &args).is_some()
        })
    })
}

/// Each row of `sql`, whose columns are all text.
async fn texts<const N: usize>(
    workspace: &Arc<Workspace>,
    catalog: &str,
    sql: &str,
) -> Result<Vec<[Option<String>; N]>, String> {
    let said = |fault| match fault {
        Fault::Failed { message, .. } => message,
        Fault::Other(error) => error.message,
    };
    let statement = workspace.run(catalog, sql, Vec::new()).await.map_err(said)?;
    let fields = (0..N).map(|i| Field::new(format!("c{i}"), DataType::Utf8, true)).collect::<Vec<_>>();
    let mut batches = statement.rows(Arc::new(Schema::new(fields)));
    let mut rows = Vec::new();
    while let Some(batch) = batches.try_next().await.map_err(|error| error.message)? {
        let columns: [_; N] = std::array::from_fn(|at| batch.column(at).as_string::<i32>().clone());
        let text = |row: usize| columns.each_ref().map(|of| of.is_valid(row).then(|| of.value(row).to_owned()));
        rows.extend((0..batch.num_rows()).map(text));
    }
    Ok(rows)
}

impl DatabricksProvider {
    /// All of `catalog` that its user may see. Nothing of it is granted yet.
    pub async fn open(workspace: Arc<Workspace>, catalog: &str) -> Result<Self, String> {
        let listed = Self::list(&workspace, catalog).await?;
        if listed.tables.is_empty() {
            return Err(format!("the user may read no table of the catalog {catalog}, or there is none"));
        }
        Ok(Self {
            workspace,
            catalog: catalog.into(),
            listed: Arc::new(listed),
            given: Arc::default(),
            context: Arc::default(),
        })
    }

    async fn list(workspace: &Arc<Workspace>, catalog: &str) -> Result<Listed, String> {
        let (tables, columns) =
            futures::try_join!(texts(workspace, catalog, TABLES), texts(workspace, catalog, COLUMNS))?;
        let whole = described(tables, columns).into_iter().map(|mut table| async move {
            let mut why = None;
            if table.columns.is_empty() {
                let name = format!("{}.{}", Databricks::quoted(&table.schema), Databricks::quoted(&table.name));
                match texts(workspace, catalog, &format!("DESCRIBE TABLE {name}")).await {
                    Ok(rows) => table.describe(rows),
                    Err(said) => why = said.trim().lines().next().map(str::to_owned),
                }
            }
            (table, why)
        });
        let whole: Vec<_> = futures::stream::iter(whole).buffered(AT_ONCE).collect().await;
        let (mut known, mut tables_of, mut unservable) = (Tables::new(), Vec::new(), Vec::new());
        for (Described { schema, name, columns, comment, column_comments }, why) in whole {
            if columns.is_empty() {
                let why = why.unwrap_or_else(|| "it has no columns".to_owned());
                let told = "Databricks does not describe it".to_owned();
                unservable.push(Unservable { schema, name, is_rpc: false, why, told });
                continue;
            }
            let why = "n6k-fusion only reads Databricks".to_owned();
            tables_of.push(Table {
                catalog: None,
                schema: schema.clone(),
                name: name.clone(),
                columns: Arc::clone(served(&columns).arrow()),
                // Databricks does not hold a table to those it declares.
                primary_keys: Vec::new(),
                unique_keys: Vec::new(),
                row_ids: false,
                verbs: vec!["select".to_owned()],
                reading_can_fail: false,
                refused: VERBS[1..].iter().map(|verb| ((*verb).to_owned(), why.clone())).collect(),
                comment,
                column_comments,
            });
            known.insert((schema, name), n6k_fusion_sql::Table { columns, row_ids: false });
        }
        Ok(Listed { tables: tables_of, unservable, described: Arc::new(known) })
    }

    fn grants(&self) -> Arc<Grants> {
        Arc::clone(&self.given.read().expect("grants lock poisoned"))
    }

    /// Whether Databricks takes each filter of `specs` for a condition over each table it is of.
    async fn tried(&self, specs: &[GrantSpec]) -> Result<Tried, Error> {
        let (trials, mut tried) = trials::<Databricks>(specs, &self.listed.tables);
        let asked = trials.into_iter().map(|trial| async move {
            let null = |n| json!({ "name": parameter_name(n), "type": "VOID" });
            let nulls = (1..=trial.names().count()).map(null).collect();
            let sql = format!("{} LIMIT 0", trial.sql);
            match self.workspace.run(&self.catalog, &sql, nulls).await {
                Ok(_) => Ok((trial, Ok(()))),
                Err(Fault::Failed { message, .. }) => {
                    let said = message.trim().lines().next().unwrap_or_default().to_owned();
                    Ok((trial, Err(said)))
                }
                Err(Fault::Other(error)) => Err(error),
            }
        });
        let said: Vec<_> = futures::stream::iter(asked).buffer_unordered(AT_ONCE).try_collect().await?;
        for (trial, said) in said {
            trial.end(said, &mut tried);
        }
        Ok(tried)
    }

    fn with(&self, listed: Arc<Listed>, context: Arc<Context>) -> Self {
        Self {
            workspace: Arc::clone(&self.workspace),
            catalog: Arc::clone(&self.catalog),
            listed,
            given: Arc::clone(&self.given),
            context,
        }
    }
}

#[async_trait]
impl Provider for DatabricksProvider {
    fn tables(&self) -> Vec<Table> {
        self.grants().shown(self.listed.tables.clone())
    }

    fn unservable(&self) -> Vec<Unservable> {
        self.grants().unservable()
    }

    async fn set_grants(&self, specs: Vec<GrantSpec>) -> Result<Problems, Error> {
        let before = self.tables();
        let tried = self.tried(&specs).await?;
        let (grants, problems) = fit(&self.listed.tables, &self.listed.unservable, specs, &before, &tried);
        *self.given.write().expect("grants lock poisoned") = Arc::new(grants);
        Ok(problems)
    }

    fn rpcs(&self) -> Vec<RpcSignature> {
        Vec::new()
    }

    async fn supports(&self, asked: &Supports) -> Supported {
        // It has no way to run a filter before what reads it.
        let relation = |name: &String| RELATIONS.contains(&name.as_str()) && name != "crossing.Granted";
        let has = |name: &String| {
            name == UNSUPPORTED_NAME || name.parse::<Type>().is_ok_and(|of| types::cast_as(&of).is_some())
        };
        Supported {
            relations: asked.relations.iter().map(relation).collect(),
            functions: asked.functions.iter().map(|name| computes(name)).collect(),
            types: asked.types.iter().map(has).collect(),
        }
    }

    fn commits(&self) -> Commits {
        Commits::Alone
    }

    fn limits(&self) -> Vec<Arc<DatabaseLimits>> {
        Vec::new()
    }

    fn bind(&self, context: &Context) -> Result<Option<Arc<dyn Provider>>, Unbound> {
        ensure_bound(&self.grants(), context)?;
        Ok(Some(Arc::new(self.with(Arc::clone(&self.listed), Arc::new(context.clone())))))
    }

    /// `None` if it is as it was.
    async fn reopened(&self) -> Result<Option<(Arc<dyn Provider>, Problems)>, Error> {
        let now = Self::list(&self.workspace, &self.catalog)
            .await
            .map_err(|why| Error::new(provider::ErrorKind::Upstream, why))?;
        let of = |table: &Table| (table.comment.clone(), table.column_comments.clone());
        let same = now.unservable == self.listed.unservable
            && now.described == self.listed.described
            && now.tables.iter().map(of).eq(self.listed.tables.iter().map(of));
        Ok((!same).then(|| (Arc::new(self.with(Arc::new(now), Arc::clone(&self.context))) as _, Vec::new())))
    }

    async fn begin(&self, _: bool) -> Result<Box<dyn provider::Transaction>, Error> {
        Ok(Box::new(Begun(self.with(Arc::clone(&self.listed), Arc::clone(&self.context)))))
    }
}

/// Each statement is alone: Databricks has no transaction here.
struct Begun(DatabricksProvider);

#[async_trait]
impl provider::Transaction for Begun {
    async fn read(&mut self, plan: Plan) -> Result<Rows, Error> {
        let Self(of) = self;
        let grants = of.grants();
        let query = Granting::<Databricks> { tables: &of.listed.described, grants: &grants }.query(&plan)?;
        let fields = query.columns.iter().map(|column| column.of.field(&column.name, true));
        let schema = Arc::new(Schema::new(fields.collect::<Vec<Field>>()));
        let values = values(query.params, &of.context)?;
        let statement = of.workspace.run(&of.catalog, &query.sql, values).await.map_err(Fault::told)?;
        Ok(Rows { schema: Arc::clone(&schema), batches: statement.rows(schema) })
    }

    async fn write(&mut self, change: Change) -> Result<Written, Error> {
        Err(Error::refused(format!(
            "a write to {}.{}: n6k-fusion only reads Databricks",
            change.write.schema, change.write.table
        )))
    }

    async fn call(&mut self, schema: &str, name: &str, _: Vec<(String, rmpv::Value)>) -> Result<Rows, Error> {
        Err(Error::refused(format!("the function {schema}.{name}")))
    }

    async fn commit(self: Box<Self>) -> Result<(), Error> {
        Ok(())
    }

    async fn rollback(self: Box<Self>) {}
}
