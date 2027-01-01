//! The contract on both kinds of database, over rows held here instead of by Python.

use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use n6k_fusion_protocol::provider::{self, Error};
use n6k_fusion_scan::hint::FilterHint;
use n6k_fusion_scan::{Rows, ScannedRows, Source, SourceTable};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Memory, Row, SECRET, batch, row};

use crate::function::{FunctionDatabase, FunctionTable, TableFunction, select};
use crate::scan::{ScanDatabase, ScanTable, Scanner, Writes};

const VERBS: &[&str] = &["select", "insert", "update", "delete"];

fn hidden() -> RecordBatch {
    batch(&[row(1, SECRET, 1.0, "x")])
}

struct Held(Arc<Memory>);

impl TableFunction for Held {
    fn batches(&self, columns: &[String], _: Vec<FilterHint>) -> Result<ScannedRows, Error> {
        Ok(select(vec![batch(&self.0.stored())], columns).map_err(Error::invalid)?.into())
    }
}

struct Hidden;

impl TableFunction for Hidden {
    fn batches(&self, columns: &[String], _: Vec<FilterHint>) -> Result<ScannedRows, Error> {
        Ok(select(vec![hidden()], columns).map_err(Error::invalid)?.into())
    }
}

struct Functions(Arc<Memory>, Arc<FunctionDatabase>);

impl Provider for Functions {
    const VERBS: &[&str] = VERBS;

    async fn make(rows: &[Row]) -> Self {
        let held = Arc::new(Memory::new(rows));
        let database = FunctionDatabase::default();
        for SourceTable { name, columns, primary_keys, .. } in held.tables() {
            let function: Arc<dyn TableFunction> =
                if name == "items" { Arc::new(Held(Arc::clone(&held))) } else { Arc::new(Hidden) };
            let table = FunctionTable {
                columns,
                primary_keys,
                function,
                inserter: held.inserter("main", &name),
                updater: held.updater("main", &name),
                deleter: held.deleter("main", &name),
                merger: None,
                comment: None,
            };
            database.add_table("main", &name, table).unwrap();
        }
        Self(held, Arc::new(database))
    }

    fn provider(&self) -> Arc<dyn provider::Provider> {
        Arc::new(n6k_fusion_scan::Scanned::new(Arc::clone(&self.1) as _))
    }

    async fn stored(&self) -> Vec<Row> {
        self.0.stored()
    }
}

impl Scanner for Held {
    /// Ignores the filters, as it may.
    fn scan(&self, _: &str, table: &str, columns: Vec<String>, _: Vec<FilterHint>) -> Result<Vec<RecordBatch>, Error> {
        let all = if table == "items" { batch(&self.0.stored()) } else { hidden() };
        let wanted: Vec<usize> = columns.iter().map(|c| all.schema().index_of(c).unwrap()).collect();
        Ok(vec![all.project(&wanted).unwrap()])
    }

    fn insert(&self, schema: &str, table: &str, rows: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        self.0.inserter(schema, table).ok_or("no such table")?.insert(rows, batches)
    }

    fn update(
        &self,
        schema: &str,
        table: &str,
        rows: SchemaRef,
        batches: Vec<RecordBatch>,
        columns: Vec<String>,
    ) -> Result<(), String> {
        self.0.updater(schema, table).ok_or("no such table")?.update(rows, batches, columns)
    }

    fn delete(&self, schema: &str, table: &str, keys: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        self.0.deleter(schema, table).ok_or("no such table")?.delete(keys, batches)
    }

    fn merge(&self, _: &str, _: &str, _: Rows, _: Rows, _: Vec<String>, _: Rows) -> Result<(), String> {
        unreachable!("it takes none")
    }
}

struct Scanned(Arc<Memory>, Arc<ScanDatabase>);

impl Provider for Scanned {
    const VERBS: &[&str] = VERBS;

    async fn make(rows: &[Row]) -> Self {
        let held = Arc::new(Memory::new(rows));
        let tables = held.tables().into_iter().map(|t| ScanTable {
            schema: t.schema,
            name: t.name,
            columns: t.columns,
            primary_keys: t.primary_keys,
        });
        let writes = Writes { insert: true, update: true, delete: true, merge: false };
        let database = ScanDatabase::new(tables.collect(), Arc::new(Held(Arc::clone(&held))), writes);
        Self(held, Arc::new(database))
    }

    fn provider(&self) -> Arc<dyn provider::Provider> {
        Arc::new(n6k_fusion_scan::Scanned::new(Arc::clone(&self.1) as _))
    }

    async fn stored(&self) -> Vec<Row> {
        self.0.stored()
    }
}

mod functions {
    n6k_fusion_testing::provider_contract!(super::Functions);
}

mod scanned {
    n6k_fusion_testing::provider_contract!(super::Scanned);
}
