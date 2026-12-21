//! A database that a remote n6k server serves.

mod client;
mod link;
mod listen;
mod plan;
pub mod probe;
mod rpc;
mod transaction;
mod types;
mod write;

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::Cursor;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::AsArray;
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::record_batch::RecordBatch;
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
use n6k_fusion_core::database::{Commits, Database, Param, Problems, Rpc, TableInfo, Unservable};
use n6k_fusion_core::functions;
use n6k_fusion_core::outage::Outage;
use n6k_fusion_core::split;
use n6k_fusion_core::transaction::Transaction as Part;
use n6k_fusion_core::types::{ColumnError, Columns, Float, Type};
use n6k_fusion_core::write::typed;
use n6k_fusion_core::write::{Output, Plan};
use n6k_fusion_protocol::frame::*;

pub use crate::client::{Dial, Remote, RemoteError, WebSocket, Wire};
use crate::client::{Opened, Socket};
pub use crate::listen::Listener;
use crate::plan::{Calls, Operation, Root, Statement, Tables, Writer};
use crate::transaction::Transaction;
use crate::types::Column;
use n6k_fusion_crossing::connection::COMPAT_ESCAPE;
use rmpv::Value;

const VERBS: [&str; 4] = ["select", "insert", "update", "delete"];
/// As `SUPPORTS` names it.
const GRANTED: &str = "crossing.Granted";

pub struct N6kDatabase {
    remote: Arc<Remote>,
    catalog: String,
    tables: Vec<TableInfo>,
    columns: Tables,
    calls: Calls,
    /// Whether the remote reads a LIKE's `compat_escape`.
    escapes: bool,
    /// Whether the remote reads `crossing.Granted`.
    granted: bool,
    rpcs: Vec<(String, String, Arc<Rpc>)>,
    unservable: Vec<Unservable>,
}

impl N6kDatabase {
    /// Connects, and opens `catalog`.
    pub async fn open(remote: &Arc<Remote>, catalog: &str) -> Result<Self, RemoteError> {
        let (lent, opened) = remote.lend(catalog).await?;
        let listed = match fetch_listing(&lent, &opened).await {
            Ok(listed) => listed,
            Err(_) if lent.is_lost() => {
                let lost = Err(lent.lost());
                remote.note(catalog, &lost);
                return lost;
            }
            Err(error) => {
                // One that was open already may have gone since, which a request does not tell apart from other errors.
                lent.open_afresh(catalog).await?;
                return Err(RemoteError::Unexpected(error.to_string()));
            }
        };
        let Listed { tables, columns, calls, granted, rpcs, unservable } = listed;
        let rpcs = rpcs.into_iter().map(|(schema, name, params)| {
            let function = rpc::Call::new(remote, catalog, &schema, &name, &params);
            (schema, name, Arc::new(Rpc { params, function: Arc::new(function) }))
        });
        let rpcs = rpcs.collect();
        let escapes = opened.capabilities.iter().any(|c| c == COMPAT_ESCAPE);
        let (remote, catalog) = (Arc::clone(remote), catalog.to_owned());
        Ok(Self { remote, catalog, tables, columns, calls, escapes, granted, rpcs, unservable })
    }

    pub fn outage(&self) -> Arc<Outage> {
        self.remote.outage(&self.catalog)
    }

    async fn read(&self, transaction: Arc<Transaction>, plan: LogicalPlan) -> Result<SendableRecordBatchStream> {
        let schema = Arc::new(plan.schema().as_arrow().clone());
        let rows = match (
            plan::read_statement(&plan, &self.columns, &self.calls, self.escapes, self.granted),
            split::scan(&plan),
        ) {
            (Ok(written), _) => answer(transaction.read(written).await?, &schema)?,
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
            let mut writer = Writer::new(&self.columns, &self.calls, self.escapes, self.granted);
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
        let rows = answer(transaction.read(written).await?, &schema)?;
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
fn answer(
    rows: BoxStream<'static, Result<RecordBatch>>,
    schema: &SchemaRef,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let columns = Columns::try_from(schema.as_ref())?;
    Ok(rows.map(move |batch| served(&batch?, &columns)).boxed())
}

fn served(batch: &RecordBatch, columns: &Columns) -> Result<RecordBatch> {
    let (sent, expected) = (batch.num_columns(), columns.arrow().fields().len());
    if sent < expected {
        return Err(RemoteError::unexpected(format!("{sent} columns in place of {expected}")).into());
    }
    let batch = n6k_fusion_crossing::types::off_wire_batch(batch).map_err(RemoteError::unexpected)?;
    Ok(columns.fit(&batch)?)
}

struct Listed {
    tables: Vec<TableInfo>,
    columns: Tables,
    calls: Calls,
    /// Whether the remote reads `crossing.Granted`.
    granted: bool,
    rpcs: Vec<(String, String, Vec<Param>)>,
    unservable: Vec<Unservable>,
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
    let (mut tables, mut columns, mut unservable) = (Vec::new(), HashMap::new(), Vec::new());
    let mut asked = VecDeque::new();
    for row in rows("tables")? {
        let name = row.str("name").ok_or_else(|| RemoteError::unexpected("a table without a name"))?.to_owned();
        asked.push_back((row.str("schema").unwrap_or("main").to_owned(), name, row));
    }
    for (schema, name, row) in asked {
        let of = vec![("schema", schema.as_str().into()), ("table", name.as_str().into())];
        let (_, arrow) = socket.request(opened.ns, OP_TABLE_SCHEMA, of, free).await?;
        let remote = StreamReader::try_new(Cursor::new(arrow), None)?.schema();
        let served = remote
            .fields()
            .iter()
            .map(|field| Column::of(field).map_err(|error| ColumnError { column: field.name().clone(), error }));
        let served = match served.collect::<Result<Vec<_>, _>>() {
            Ok(served) => served,
            Err(error) => {
                let told = "its schema has a type that is not supported";
                unservable.push(Unservable { schema, name, is_rpc: false, why: error.to_string(), told });
                continue;
            }
        };
        let verbs = row.strings("verbs");
        let unique = row.get("unique_keys").and_then(|k| k.as_array()).into_iter().flatten();
        let names = |key: &Value| key.as_array()?.iter().map(|c| c.as_str().map(str::to_owned)).collect();
        let unique = unique.map(names).collect::<Option<Vec<Vec<String>>>>();
        let unique_keys = unique.ok_or_else(|| RemoteError::unexpected("a unique key that is not names"))?;
        tables.push(TableInfo {
            schema: schema.clone(),
            name: name.clone(),
            columns: plan::served(&served),
            primary_keys: row.strings("primary_keys"),
            unique_keys,
            row_ids: row.bool("row_ids").unwrap_or(true)
                && !served.iter().any(|c| c.name.eq_ignore_ascii_case("rowid")),
            verbs: VERBS.into_iter().filter(|verb| verbs.iter().any(|v| v == verb)).collect(),
        });
        columns.insert((schema, name), served);
    }
    let mut calls = Calls::new();
    let mut granted = false;
    if opened.capabilities.iter().any(|c| c == CAP_SUPPORTS) {
        let all = functions::calls();
        let mut names: Vec<&str> = all.iter().map(|(_, substrait, _)| *substrait).collect();
        names.sort_unstable();
        names.dedup();
        let ask = vec![("functions", strings(&names)), ("relations", strings(&[GRANTED]))];
        let (answers, _) = socket.request(opened.ns, OP_SUPPORTS, ask, free).await?;
        let said = |key: &str| -> Result<Vec<bool>, RemoteError> {
            let each = answers.iter().find_map(|h| h.get(key)?.as_array().cloned()).unwrap_or_default();
            each.iter()
                .map(Value::as_bool)
                .collect::<Option<_>>()
                .ok_or_else(|| RemoteError::unexpected(format!("{key} that are not all answers")))
        };
        let supported: HashSet<&str> =
            names.iter().zip(said("functions")?).filter(|(_, yes)| *yes).map(|(name, _)| *name).collect();
        calls.extend(
            all.into_iter()
                .filter(|(_, substrait, _)| supported.contains(substrait))
                .map(|(name, _, args)| (name.to_owned(), args)),
        );
        granted = said("relations")?.first() == Some(&true);
    } else if opened.capabilities.iter().any(|c| c == "has_function") {
        for (name, _, args) in functions::calls() {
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
                Err(why) => {
                    let told = "its parameters are not supported";
                    unservable.push(Unservable { schema, name, is_rpc: true, why, told });
                }
            }
        }
    }
    Ok(Listed { tables, columns, calls, granted, rpcs, unservable })
}

#[async_trait]
impl Database for N6kDatabase {
    fn tables(&self) -> Vec<TableInfo> {
        self.tables.clone()
    }

    fn unservable(&self) -> Vec<Unservable> {
        self.unservable.clone()
    }

    /// A numeric of Postgres's is read as a double, or fails. The remote does not say which those are.
    fn reading_can_fail(&self, schema: &str, table: &str) -> bool {
        let table = self.table(schema, table);
        table.is_some_and(|t| t.columns.iter().any(|c| c.data_type == Type::Float(Float::F64)))
    }

    fn can_run(&self, read: &LogicalPlan) -> bool {
        split::scan(read).is_some()
            || plan::read_statement(read, &self.columns, &self.calls, self.escapes, self.granted).is_ok()
    }

    /// One that has none refuses what would need them itself: the protocol does not say which do.
    fn commits(&self) -> Commits {
        Commits::Transactions
    }

    async fn begin(&self, single_read: bool) -> Result<Arc<dyn Part>> {
        Ok(Arc::new(Transaction::new(&self.remote, &self.catalog, single_read)))
    }

    async fn execute(&self, transaction: Arc<dyn Part>, plan: Plan) -> Result<Output> {
        let transaction = n6k_fusion_core::transaction::of::<Transaction>(transaction)?;
        match plan {
            Plan::Read(plan) => Ok(Output::Rows(self.read(transaction, plan).await?)),
            Plan::Write(write) => self.write(transaction, *write).await,
        }
    }

    /// An error too where the remote does not serve it: that may be for a while.
    async fn reopened(&self) -> Result<Option<(Arc<dyn Database>, Problems)>, String> {
        let opened = Self::open(&self.remote, &self.catalog).await.map_err(|e| e.to_string())?;
        Ok(Some((Arc::new(opened), Problems::new())))
    }

    fn rpcs(&self) -> Vec<(String, String, Arc<Rpc>)> {
        self.rpcs.clone()
    }
}
