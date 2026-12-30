//! A database whose tables a `Scanner` computes per query (a Python `Database` subclass).

use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use n6k_fusion_common::context::blocking;
use n6k_fusion_common::types::Columns;
use n6k_fusion_protocol::provider::{Error, ErrorKind};
use n6k_fusion_scan::hint::{FilterHint, hints};
use n6k_fusion_scan::{
    Deleter, Expr, Inserter, Merger, Rows, ScannedRows, Source, SourceTable, Updater, can_have_row_ids,
};

/// Blocking; `scan` is called for each scan of a table, so more than once by a query that joins it to
/// itself, with the columns that scan needs.
pub trait Scanner: Send + Sync {
    fn scan(
        &self,
        schema: &str,
        table: &str,
        columns: Vec<String>,
        filters: Vec<FilterHint>,
    ) -> Result<Vec<RecordBatch>, String>;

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

    fn merge(
        &self,
        schema: &str,
        table: &str,
        inserts: Rows,
        updates: Rows,
        columns: Vec<String>,
        deletes: Rows,
    ) -> Result<(), String>;
}

/// Which writes a scanner takes.
#[derive(Clone, Copy, Default)]
pub struct Writes {
    pub insert: bool,
    pub update: bool,
    pub delete: bool,
    pub merge: bool,
}

pub struct ScanTable {
    pub schema: String,
    pub name: String,
    pub columns: Columns,
    pub primary_keys: Vec<String>,
}

pub struct ScanDatabase {
    tables: Vec<ScanTable>,
    scanner: Arc<dyn Scanner>,
    writes: Writes,
}

impl ScanDatabase {
    pub fn new(tables: Vec<ScanTable>, scanner: Arc<dyn Scanner>, writes: Writes) -> Self {
        Self { tables, scanner, writes }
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

#[async_trait]
impl Source for ScanDatabase {
    fn tables(&self) -> Vec<SourceTable> {
        self.tables
            .iter()
            .map(|t| SourceTable {
                schema: t.schema.clone(),
                name: t.name.clone(),
                columns: t.columns.clone(),
                primary_keys: t.primary_keys.clone(),
                unique_keys: Vec::new(),
                row_ids: can_have_row_ids(&t.primary_keys, &t.columns),
                verbs: [
                    ("select", true),
                    ("insert", self.writes.insert),
                    ("update", self.writes.update),
                    ("delete", self.writes.delete),
                ]
                .into_iter()
                .filter(|(_, takes)| *takes)
                .map(|(verb, _)| verb.to_owned())
                .collect(),
                reading_can_fail: false,
                comment: None,
            })
            .collect()
    }

    async fn scan(
        &self,
        schema: &str,
        table: &str,
        columns: &[String],
        filters: &[Expr],
        _: Option<&Expr>,
    ) -> Result<ScannedRows, Error> {
        let hints = hints(filters);
        let (scanner, schema, table, columns) =
            (Arc::clone(&self.scanner), schema.to_owned(), table.to_owned(), columns.to_vec());
        let batches = blocking(move || scanner.scan(&schema, &table, columns, hints))
            .await
            .map_err(|e| Error::new(ErrorKind::Internal, e.to_string()))?
            .map_err(|e| Error::new(ErrorKind::Upstream, e))?;
        Ok(batches.into())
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

    fn merger(&self, schema: &str, table: &str) -> Option<Arc<dyn Merger>> {
        self.writer(schema, table, self.writes.merge).map(|w| w as Arc<dyn Merger>)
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

impl Merger for ScanWriter {
    fn merge(&self, inserts: Rows, updates: Rows, columns: Vec<String>, deletes: Rows) -> Result<(), String> {
        self.scanner.merge(&self.schema, &self.table, inserts, updates, columns, deletes)
    }
}
