//! A database that a remote n6k server serves.

mod client;
mod link;
mod listen;
mod plan;
mod rpc;
mod transaction;
mod types;
mod write;

use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::io::Cursor;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::AsArray;
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::{DFSchema, TableReference};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::{Expr, LogicalPlan, TableScan};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::SessionContext;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_core::checked::with_overflow_errors;
use n6k_fusion_core::database::{Commits, Database, Param, Problems, Rpc, TableInfo};
use n6k_fusion_core::functions;
use n6k_fusion_core::split;
use n6k_fusion_core::transaction::Transaction as Part;
use n6k_fusion_core::types::Type;
use n6k_fusion_core::write::typed;
use n6k_fusion_core::write::{Output, Plan, fitted};
use n6k_fusion_crossing::frame::*;

pub use crate::client::{Dial, Remote, RemoteError, WebSocket, Wire};
use crate::client::{Opened, Socket};
pub use crate::listen::Listener;
use crate::plan::{Calls, Operation, Root, Statement, Tables, Writer};
use crate::transaction::Transaction;
use crate::types::Column;
use rmpv::Value;

const VERBS: [&str; 4] = ["select", "insert", "update", "delete"];

pub struct N6kDatabase {
    remote: Arc<Remote>,
    catalog: String,
    tables: Vec<TableInfo>,
    columns: Tables,
    calls: Calls,
    rpcs: Vec<(String, String, Arc<Rpc>)>,
}

impl N6kDatabase {
    /// Connects, and opens `catalog`. Its tables that cannot be served are left out, and given with why.
    pub async fn open(remote: &Arc<Remote>, catalog: &str) -> Result<(Self, Problems), RemoteError> {
        let (lent, opened) = remote.lend(catalog).await?;
        let listed = match fetch_listing(&lent, &opened).await {
            Ok(listed) => listed,
            Err(_) if lent.is_lost() => return Err(lent.lost()),
            Err(error) => {
                // One that was open already may have gone since, which a request does not tell apart from other errors.
                lent.open_afresh(catalog).await?;
                return Err(RemoteError::Unexpected(error.to_string()));
            }
        };
        let Listed { tables, columns, calls, rpcs, problems } = listed;
        let rpcs = rpcs.into_iter().map(|(schema, name, params)| {
            let function = rpc::Call::new(remote, catalog, &schema, &name, &params);
            (schema, name, Arc::new(Rpc { params, function: Arc::new(function) }))
        });
        let rpcs = rpcs.collect();
        Ok((Self { remote: Arc::clone(remote), catalog: catalog.to_owned(), tables, columns, calls, rpcs }, problems))
    }

    async fn read(&self, transaction: Arc<Transaction>, plan: LogicalPlan) -> Result<SendableRecordBatchStream> {
        let schema = Arc::new(plan.schema().as_arrow().clone());
        let rows = match (plan::read_statement(&plan, &self.columns, &self.calls), split::scan(&plan)) {
            (Ok(written), _) => answer(transaction.read(written).await?, Arc::clone(&schema)),
            (Err(_), Some((scan, visible))) => self.scan(transaction, scan, visible).await?,
            (Err(error), _) => return Err(error),
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)))
    }

    /// The columns a remote table has here, and there.
    fn table_and_columns(&self, name: &TableReference) -> Result<(TableInfo, &[Column])> {
        let key = (name.schema().unwrap_or("main").to_owned(), name.table().to_owned());
        match (self.table(&key.0, &key.1), self.columns.get(&key)) {
            (Some(table), Some(columns)) => Ok((table, columns)),
            _ => Err(DataFusionError::Plan(format!("the remote has no table {name}"))),
        }
    }

    /// `names` of the rows that meet `visible`, then any more columns it takes to tell, and what is still to be applied
    /// of it here.
    fn rows_statement(
        &self,
        name: &TableReference,
        mut names: Vec<String>,
        visible: Option<&Expr>,
    ) -> Result<(Statement, SchemaRef, Option<Expr>)> {
        let (table, columns) = self.table_and_columns(name)?;
        let readable = table.readable();
        let visible = visible.map(|v| typed(v, &readable)).transpose()?;
        let sent = |names: &[String], visible: Option<&Expr>| {
            let mut writer = Writer::new(&self.columns, &self.calls);
            let relation = writer.read(name, columns, names, visible)?;
            writer.statement(vec![Root { does: Operation::Read(relation.json), width: relation.width }])
        };
        let (written, here) = match sent(&names, visible.as_ref()) {
            Ok(written) => (written, None),
            Err(_) => {
                add_columns(&mut names, &visible);
                (sent(&names, None)?, visible)
            }
        };
        let fields = names.iter().map(|n| readable.field_with_name(n).cloned()).collect::<Result<Vec<_>, _>>()?;
        Ok((written, Arc::new(Schema::new(fields)), here))
    }

    /// A scan some part of which is not for the remote: what that is of runs here. Its grant's filter comes first, so that
    /// nothing of the client's meets a hidden row.
    async fn scan(
        &self,
        transaction: Arc<Transaction>,
        scan: &TableScan,
        visible: Option<&Expr>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let wanted: Vec<String> = scan.projected_schema.fields().iter().map(|f| f.name().clone()).collect();
        let mut names = wanted.clone();
        add_columns(&mut names, &scan.filters);
        let (written, schema, here) = self.rows_statement(&scan.table_name, names, visible)?;
        let checks =
            here.iter().map(|v| condition(v, &schema)).chain(scan.filters.iter().map(|f| condition(f, &schema)));
        let checks = checks.collect::<Result<Vec<_>>>()?;
        let rows = answer(transaction.read(written).await?, schema);
        let places: Vec<usize> = (0..wanted.len()).collect();
        let state = (rows, checks, scan.skip.unwrap_or(0), scan.fetch.unwrap_or(usize::MAX));
        let rows = futures::stream::try_unfold(state, move |(mut rows, checks, mut skip, mut left)| {
            let places = places.clone();
            async move {
                if left == 0 {
                    return Ok(None);
                }
                let Some(mut batch) = rows.try_next().await? else { return Ok(None) };
                for check in &checks {
                    let keeps = check.evaluate(&batch)?.into_array(batch.num_rows())?;
                    let keeps = keeps.as_boolean_opt();
                    let keeps = keeps.ok_or_else(|| DataFusionError::Plan("a filter is not a condition".to_owned()))?;
                    batch = filter_record_batch(&batch, keeps)?;
                }
                let skipped = skip.min(batch.num_rows());
                skip -= skipped;
                let batch = batch.slice(skipped, left.min(batch.num_rows() - skipped));
                left -= batch.num_rows();
                Ok::<_, DataFusionError>(Some((batch.project(&places)?, (rows, checks, skip, left))))
            }
        });
        Ok(rows.boxed())
    }
}

fn add_columns<'a>(names: &mut Vec<String>, exprs: impl IntoIterator<Item = &'a Expr>) {
    for column in exprs.into_iter().flat_map(Expr::column_refs) {
        if !names.contains(&column.name) {
            names.push(column.name.clone());
        }
    }
}

/// `expr` over the columns of `schema`, whatever table it says they are of.
fn condition(expr: &Expr, schema: &SchemaRef) -> Result<Arc<dyn PhysicalExpr>> {
    let of = DFSchema::try_from(schema.as_ref().clone())?;
    SessionContext::new().create_physical_expr(with_overflow_errors(typed(expr, schema)?, &of)?.data, &of)
}

/// What the remote answers, by place, as the columns of `schema`. It may send one for the rows to be counted by.
fn answer(rows: BoxStream<'static, Result<RecordBatch>>, schema: SchemaRef) -> BoxStream<'static, Result<RecordBatch>> {
    rows.map(move |batch| served(&batch?, &schema)).boxed()
}

fn served(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    if batch.num_columns() < schema.fields().len() {
        let (sent, expected) = (batch.num_columns(), schema.fields().len());
        return Err(RemoteError::unexpected(format!("{sent} columns in place of {expected}")).into());
    }
    let columns = batch.columns().iter().zip(schema.fields()).map(|(values, field)| fitted(values, field));
    let count = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(Arc::clone(schema), columns.collect::<Result<_>>()?, &count)?)
}

struct Listed {
    tables: Vec<TableInfo>,
    columns: Tables,
    calls: Calls,
    rpcs: Vec<(String, String, Vec<Param>)>,
    problems: Problems,
}

async fn fetch_listing(socket: &Socket, opened: &Opened) -> Result<Listed> {
    let free = |_: usize| Ok(());
    let (answers, _) = socket.request(opened.ns, OP_TABLES_LIST, vec![("table_functions", true.into())], free).await?;
    let rows = |key: &str| -> Result<Vec<Header>, RemoteError> {
        let lists: Vec<_> = answers.iter().filter_map(|h| h.get(key)?.as_array()).collect();
        if lists.is_empty() {
            return Err(RemoteError::unexpected(format!("no {key}")));
        }
        let row = |row: &Value| row.as_map().map(|row| Header::of(row.clone()));
        let rows = lists.into_iter().flatten().map(|given| row(given).ok_or(key));
        rows.collect::<Result<_, _>>().map_err(|key| RemoteError::unexpected(format!("a row of {key} that is no map")))
    };
    let (mut tables, mut columns, mut problems) = (Vec::new(), HashMap::new(), Problems::new());
    let mut asked = VecDeque::new();
    for row in rows("tables")? {
        let name = row.str("name").ok_or_else(|| RemoteError::unexpected("a table without a name"))?.to_owned();
        asked.push_back((row.str("schema").unwrap_or("main").to_owned(), name, row));
    }
    for (schema, name, row) in asked {
        let of = vec![("schema", schema.as_str().into()), ("table", name.as_str().into())];
        let (_, arrow) = socket.request(opened.ns, OP_TABLE_SCHEMA, of, free).await?;
        let remote = StreamReader::try_new(Cursor::new(arrow), None)?.schema();
        let mut served = Vec::new();
        for field in remote.fields() {
            match Column::of(field) {
                Some(column) => served.push(column),
                None => {
                    let why =
                        format!("the type of its column {:?}, {}, is not served", field.name(), field.data_type());
                    problems.push((format!("{schema}.{name}"), why));
                    break;
                }
            }
        }
        if served.len() < remote.fields().len() {
            continue;
        }
        let arrow_schema: SchemaRef = Arc::new(Schema::new(
            served.iter().map(|c| Field::new(&c.name, c.data_type.clone(), true)).collect::<Vec<_>>(),
        ));
        let verbs = row.strings("verbs");
        let unique = row.get("unique_keys").and_then(|k| k.as_array()).into_iter().flatten();
        let names = |key: &Value| key.as_array()?.iter().map(|c| c.as_str().map(str::to_owned)).collect();
        let unique = unique.map(names).collect::<Option<Vec<Vec<String>>>>();
        let unique_keys = unique.ok_or_else(|| RemoteError::unexpected("a unique key that is not names"))?;
        tables.push(TableInfo {
            schema: schema.clone(),
            name: name.clone(),
            schema_ipc: std::mem::take(StreamWriter::try_new(Vec::new(), &arrow_schema)?.get_mut()),
            arrow_schema,
            primary_keys: row.strings("primary_keys"),
            unique_keys,
            row_ids: row.bool("row_ids").unwrap_or(true)
                && !served.iter().any(|c| c.name.eq_ignore_ascii_case("rowid")),
            verbs: VERBS.into_iter().filter(|verb| verbs.iter().any(|v| v == verb)).collect(),
        });
        columns.insert((schema, name), served);
    }
    let mut calls = Calls::new();
    if opened.capabilities.iter().any(|c| c == "has_function") {
        for (name, args) in functions::calls() {
            let ask =
                vec![("name", name.into()), ("args", strings(&args.iter().map(Type::to_string).collect::<Vec<_>>()))];
            let (answers, _) = socket.request(opened.ns, OP_HAS_FUNCTION, ask, free).await?;
            if answers.iter().any(|h| h.bool("exists") == Some(true)) {
                calls.insert((name.to_owned(), args));
            }
        }
    }
    let mut rpcs = Vec::new();
    if opened.capabilities.iter().any(|c| c == "rpc_signatures") {
        for row in rows("table_functions")? {
            let name = row.str("name").ok_or_else(|| RemoteError::unexpected("a function without a name"))?.to_owned();
            let schema = row.str("schema").unwrap_or("main").to_owned();
            match rpc::params(&row) {
                Ok(params) => rpcs.push((schema, name, params)),
                Err(why) => problems.push((format!("{schema}.{name}"), why)),
            }
        }
    }
    Ok(Listed { tables, columns, calls, rpcs, problems })
}

#[async_trait]
impl Database for N6kDatabase {
    fn tables(&self) -> Vec<TableInfo> {
        self.tables.clone()
    }

    /// A numeric of Postgres's is read as a double, or fails. The remote does not say which those are.
    fn reading_can_fail(&self, schema: &str, table: &str) -> bool {
        let table = self.table(schema, table);
        table.is_some_and(|t| t.arrow_schema.fields().iter().any(|f| *f.data_type() == DataType::Float64))
    }

    fn can_run(&self, read: &LogicalPlan) -> bool {
        split::scan(read).is_some() || plan::read_statement(read, &self.columns, &self.calls).is_ok()
    }

    /// One that has none refuses what would need them itself: the protocol does not say which do.
    fn commits(&self) -> Commits {
        Commits::Transactions
    }

    async fn begin(&self, single_read: bool) -> Result<Arc<dyn Part>> {
        Ok(Arc::new(Transaction::new(&self.remote, &self.catalog, single_read)))
    }

    async fn execute(&self, transaction: Arc<dyn Part>, plan: Plan) -> Result<Output> {
        let transaction: Arc<dyn Any + Send + Sync> = transaction;
        let transaction = transaction.downcast::<Transaction>();
        let transaction =
            transaction.map_err(|_| DataFusionError::Internal("another database's transaction".to_owned()))?;
        match plan {
            Plan::Read(plan) => Ok(Output::Rows(self.read(transaction, plan).await?)),
            Plan::Write(write) => self.write(transaction, *write).await,
        }
    }

    /// With no tables, where the remote no longer serves it.
    async fn reopened(&self) -> Result<Option<(Arc<dyn Database>, Problems)>, String> {
        match Self::open(&self.remote, &self.catalog).await {
            Ok((opened, problems)) => Ok(Some((Arc::new(opened), problems))),
            Err(RemoteError::NotServed(message)) => {
                let gone = self.tables.iter().map(|t| (format!("{}.{}", t.schema, t.name), message.clone())).collect();
                let (remote, catalog) = (Arc::clone(&self.remote), self.catalog.clone());
                let (columns, calls) = (HashMap::new(), Calls::new());
                let empty = Self { remote, catalog, tables: Vec::new(), columns, calls, rpcs: Vec::new() };
                Ok(Some((Arc::new(empty), gone)))
            }
            Err(error) => Err(error.to_string()),
        }
    }

    fn rpcs(&self) -> Vec<(String, String, Arc<Rpc>)> {
        self.rpcs.clone()
    }

    fn has_function(&self, name: &str, args: &[Type]) -> bool {
        functions::has_function(name, args)
    }
}
