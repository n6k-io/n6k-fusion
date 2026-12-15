//! A database whose tables a `Scanner` computes per query (a Python `Database` subclass).

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::catalog::memory::MemTable;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::datasource::TableType;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;

use n6k_fusion_core::database::{Database, Deleter, Inserter, TableInfo, Updater};
use n6k_fusion_core::transaction::Transactions;

/// A comparison a scan may use to read less; the rows it returns are filtered again regardless.
pub struct FilterHint {
    pub column: String,
    pub op: &'static str,
    pub value: HintValue,
}

pub enum HintValue {
    Int(i64),
    Float(f64),
    Str(String),
    Bool(bool),
}

/// Blocking; `scan` is called for each scan of a table, so more than once by a query that joins it to
/// itself, with the columns that scan needs.
pub trait Scanner: Send + Sync {
    fn scan(&self, schema: &str, table: &str, columns: Vec<String>, filters: Vec<FilterHint>)
    -> Result<Vec<RecordBatch>, String>;

    /// Writes, called at COMMIT; each is called only if `Writes` says the scanner takes it.
    fn insert(&self, schema: &str, table: &str, rows: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String>;

    fn update(
        &self,
        schema: &str,
        table: &str,
        rows: SchemaRef,
        batches: Vec<RecordBatch>,
        columns: Vec<String>,
    ) -> Result<(), String>;

    fn delete(&self, schema: &str, table: &str, keys: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String>;
}

/// Which writes a scanner takes.
#[derive(Clone, Copy, Default)]
pub struct Writes {
    pub insert: bool,
    pub update: bool,
    pub delete: bool,
}

pub struct ScanTable {
    pub schema: String,
    pub name: String,
    pub arrow_schema: SchemaRef,
    pub schema_ipc: Vec<u8>,
    pub primary_keys: Vec<String>,
}

pub struct ScanDatabase {
    tables: Vec<ScanTable>,
    scanner: Arc<dyn Scanner>,
    writes: Writes,
}

impl ScanDatabase {
    pub fn new(tables: Vec<ScanTable>, scanner: Arc<dyn Scanner>, writes: Writes) -> Self {
        Self {
            tables,
            scanner,
            writes,
        }
    }

    fn writer(&self, schema: &str, table: &str, takes: bool) -> Option<Arc<ScanWriter>> {
        (takes && self.find(schema, table).is_some()).then(|| {
            Arc::new(ScanWriter {
                schema: schema.to_owned(),
                table: table.to_owned(),
                scanner: Arc::clone(&self.scanner),
            })
        })
    }

    fn find(&self, schema: &str, table: &str) -> Option<&ScanTable> {
        self.tables.iter().find(|t| t.schema == schema && t.name == table)
    }
}

impl Database for ScanDatabase {
    fn tables(&self) -> Vec<TableInfo> {
        self.tables
            .iter()
            .map(|t| TableInfo {
                schema: t.schema.clone(),
                name: t.name.clone(),
                arrow_schema: Arc::clone(&t.arrow_schema),
                schema_ipc: t.schema_ipc.clone(),
                primary_keys: t.primary_keys.clone(),
                verbs: [
                    ("select", true),
                    ("insert", self.writes.insert),
                    ("update", self.writes.update),
                    ("delete", self.writes.delete),
                ]
                .into_iter()
                .filter_map(|(verb, takes)| takes.then_some(verb))
                .collect(),
            })
            .collect()
    }

    fn table_provider(&self, schema: &str, table: &str, _: Option<&Transactions>) -> Option<Arc<dyn TableProvider>> {
        let found = self.find(schema, table)?;
        Some(Arc::new(ScannedTable {
            schema: schema.to_owned(),
            table: table.to_owned(),
            arrow_schema: Arc::clone(&found.arrow_schema),
            scanner: Arc::clone(&self.scanner),
        }))
    }

    fn inserter(&self, schema: &str, table: &str) -> Option<Arc<dyn Inserter>> {
        self.writer(schema, table, self.writes.insert).map(|w| w as Arc<dyn Inserter>)
    }

    fn updater(&self, schema: &str, table: &str) -> Option<Arc<dyn Updater>> {
        self.writer(schema, table, self.writes.update).map(|w| w as Arc<dyn Updater>)
    }

    fn deleter(&self, schema: &str, table: &str) -> Option<Arc<dyn Deleter>> {
        self.writer(schema, table, self.writes.delete).map(|w| w as Arc<dyn Deleter>)
    }

    fn has_function(&self, name: &str, args: &[String]) -> bool {
        n6k_fusion_core::functions::has_function(name, args)
    }
}

struct ScanWriter {
    schema: String,
    table: String,
    scanner: Arc<dyn Scanner>,
}

impl Inserter for ScanWriter {
    fn insert(&self, schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        self.scanner.insert(&self.schema, &self.table, schema, batches)
    }
}

impl Updater for ScanWriter {
    fn update(&self, rows: SchemaRef, batches: Vec<RecordBatch>, columns: Vec<String>) -> Result<(), String> {
        self.scanner.update(&self.schema, &self.table, rows, batches, columns)
    }
}

impl Deleter for ScanWriter {
    fn delete(&self, keys: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        self.scanner.delete(&self.schema, &self.table, keys, batches)
    }
}

struct ScannedTable {
    schema: String,
    table: String,
    arrow_schema: SchemaRef,
    scanner: Arc<dyn Scanner>,
}

impl std::fmt::Debug for ScannedTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ScannedTable({}.{})", self.schema, self.table)
    }
}

fn hint(filter: &Expr) -> Option<FilterHint> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = filter else {
        return None;
    };
    let (column, value, op) = match (left.as_ref(), right.as_ref()) {
        (Expr::Column(c), Expr::Literal(v, _)) => (c, v, *op),
        (Expr::Literal(v, _), Expr::Column(c)) => (c, v, op.swap()?),
        _ => return None,
    };
    let op = match op {
        Operator::Eq => "=",
        Operator::NotEq => "!=",
        Operator::Lt => "<",
        Operator::LtEq => "<=",
        Operator::Gt => ">",
        Operator::GtEq => ">=",
        _ => return None,
    };
    let value = match value {
        ScalarValue::Int8(Some(v)) => HintValue::Int((*v).into()),
        ScalarValue::Int16(Some(v)) => HintValue::Int((*v).into()),
        ScalarValue::Int32(Some(v)) => HintValue::Int((*v).into()),
        ScalarValue::Int64(Some(v)) => HintValue::Int(*v),
        ScalarValue::Float32(Some(v)) => HintValue::Float((*v).into()),
        ScalarValue::Float64(Some(v)) => HintValue::Float(*v),
        ScalarValue::Utf8(Some(v)) | ScalarValue::Utf8View(Some(v)) | ScalarValue::LargeUtf8(Some(v)) => {
            HintValue::Str(v.clone())
        }
        ScalarValue::Boolean(Some(v)) => HintValue::Bool(*v),
        _ => return None,
    };
    Some(FilterHint {
        column: column.name.clone(),
        op,
        value,
    })
}

#[async_trait]
impl TableProvider for ScannedTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.arrow_schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let all: Vec<usize> = (0..self.arrow_schema.fields().len()).collect();
        let wanted = projection.unwrap_or(&all);
        // A scan that needs no columns (`count(*)`) still needs the row count: ask for one column.
        let asked: Vec<usize> = if wanted.is_empty() { vec![0] } else { wanted.to_vec() };
        let columns: Vec<String> = asked.iter().map(|&i| self.arrow_schema.field(i).name().clone()).collect();
        let hints: Vec<FilterHint> = filters.iter().filter_map(hint).collect();
        let (scanner, schema, table) = (Arc::clone(&self.scanner), self.schema.clone(), self.table.clone());
        let batches = n6k_fusion_core::context::blocking(move || scanner.scan(&schema, &table, columns, hints))
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .map_err(DataFusionError::Execution)?;
        let projected = Arc::new(self.arrow_schema.project(wanted)?);
        let batches = if wanted.is_empty() {
            batches
                .iter()
                .map(|b| {
                    RecordBatch::try_new_with_options(
                        Arc::new(Schema::empty()),
                        Vec::new(),
                        &RecordBatchOptions::new().with_row_count(Some(b.num_rows())),
                    )
                })
                .collect::<Result<Vec<_>, _>>()?
        } else {
            batches
        };
        MemTable::try_new(projected, vec![batches])?.scan(state, None, &[], limit).await
    }
}
