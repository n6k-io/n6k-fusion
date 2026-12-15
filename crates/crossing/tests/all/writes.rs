//! Writes held for a database without transactions.

use std::sync::{Arc, Mutex};

use datafusion::arrow::array::{Int8Array, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::catalog::memory::MemTable;
use n6k_fusion_core::database::{Database, TableInfo, Updater};
use n6k_fusion_core::transaction::Transactions;
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::info;
use n6k_fusion_testing::plans::{captured, literal};
use n6k_fusion_testing::{run, serving};
use serde_json::{Value as Json, json};

/// `main.items (id BIGINT, small TINYINT)`, and what it was told to change.
struct Small {
    schema: SchemaRef,
    updates: Arc<Updates>,
}

#[derive(Default)]
struct Updates(Mutex<Vec<RecordBatch>>);

impl Updater for Updates {
    fn update(&self, _: SchemaRef, batches: Vec<RecordBatch>, _: Vec<String>) -> Result<(), String> {
        self.0.lock().unwrap().extend(batches);
        Ok(())
    }
}

impl Database for Small {
    fn tables(&self) -> Vec<TableInfo> {
        vec![info("items", &self.schema, &["select", "update"])]
    }

    fn table_provider(&self, _: &str, _: &str, _: Option<&Transactions>) -> Option<Arc<dyn TableProvider>> {
        let columns: Vec<Arc<dyn datafusion::arrow::array::Array>> =
            vec![Arc::new(Int64Array::from(vec![1])), Arc::new(Int8Array::from(vec![5]))];
        let held = RecordBatch::try_new(Arc::clone(&self.schema), columns).unwrap();
        Some(Arc::new(MemTable::try_new(Arc::clone(&self.schema), vec![vec![held]]).unwrap()))
    }

    fn updater(&self, _: &str, _: &str) -> Option<Arc<dyn Updater>> {
        Some(Arc::clone(&self.updates) as _)
    }
}

async fn set_small(value: &str) -> (Result<(), String>, Vec<RecordBatch>) {
    let fields = vec![Field::new("id", DataType::Int64, true), Field::new("small", DataType::Int8, true)];
    let updates = Arc::new(Updates::default());
    let database = Small { schema: Arc::new(Schema::new(fields)), updates: Arc::clone(&updates) };
    let mut client = Client::new(&serving([("db", Arc::new(database))]), &["db"]).await;
    let plan = captured("update", &[
        ("targetColumns", json!(["id", "small"])),
        ("condition", Json::Null),
        ("setColumns", json!(["small"])),
        ("values", json!([literal("i64", value)])),
    ]);
    let link = client.link(1, None);
    let outcome = match client.run(link, &plan).await {
        Ok(_) => client.end(link, "COMMIT").await,
        Err(error) => Err(error),
    };
    let told = updates.0.lock().unwrap().clone();
    (outcome, told)
}

#[test]
fn update_that_fits_its_column_is_handed_over() {
    let (outcome, told) = run(set_small("100"));
    assert_eq!(outcome, Ok(()));
    assert_eq!(told[0].column(1).as_ref(), &Int8Array::from(vec![100]));
}

#[test]
fn update_that_does_not_fit_its_column_is_an_error() {
    let (outcome, told) = run(set_small("300"));
    assert!(told.is_empty(), "{told:?}");
    assert!(outcome.unwrap_err().contains("300"));
}
