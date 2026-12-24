//! A MERGE, which a table with a merge hook is handed as one.

use std::sync::{Arc, Mutex};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use n6k_fusion_protocol::provider::Error;
use n6k_fusion_scan::{Deleter, Expr, Inserter, Merger, Rows, ScannedRows, Source, SourceTable, Updater};
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{Memory, open_to_all, row, rows};
use n6k_fusion_testing::{plans, run, serving};

type Merged = Arc<Mutex<Vec<(usize, usize, Vec<String>, usize)>>>;

/// `Memory`, but for a merge hook that only keeps how many rows it was given of each kind.
struct Merges(Memory, Merged);

struct Keeps(Merged);

impl Merger for Keeps {
    fn merge(&self, inserts: Rows, updates: Rows, columns: Vec<String>, deletes: Rows) -> Result<(), String> {
        let count = |of: &Rows| of.batches.iter().map(RecordBatch::num_rows).sum();
        // New rows are whole; the others are by primary key.
        assert_eq!(rows(&inserts.batches).len(), count(&inserts));
        assert_eq!(deletes.schema.fields().len(), 1);
        self.0.lock().unwrap().push((count(&inserts), count(&updates), columns, count(&deletes)));
        Ok(())
    }
}

/// A MERGE is not handed to these.
struct Never;

impl Inserter for Never {
    fn insert(&self, _: SchemaRef, _: Vec<RecordBatch>) -> Result<(), String> {
        Err("called for a MERGE".to_owned())
    }
}

impl Updater for Never {
    fn update(&self, _: SchemaRef, _: Vec<RecordBatch>, _: Vec<String>) -> Result<(), String> {
        Err("called for a MERGE".to_owned())
    }
}

impl Deleter for Never {
    fn delete(&self, _: SchemaRef, _: Vec<RecordBatch>) -> Result<(), String> {
        Err("called for a MERGE".to_owned())
    }
}

#[async_trait]
impl Source for Merges {
    fn tables(&self) -> Vec<SourceTable> {
        self.0.tables()
    }

    async fn scan(
        &self,
        schema: &str,
        table: &str,
        columns: &[String],
        filters: &[Expr],
        visible: Option<&Expr>,
    ) -> Result<ScannedRows, Error> {
        self.0.scan(schema, table, columns, filters, visible).await
    }

    fn inserter(&self, _: &str, _: &str) -> Option<Arc<dyn Inserter>> {
        Some(Arc::new(Never))
    }

    fn updater(&self, _: &str, _: &str) -> Option<Arc<dyn Updater>> {
        Some(Arc::new(Never))
    }

    fn deleter(&self, _: &str, _: &str) -> Option<Arc<dyn Deleter>> {
        Some(Arc::new(Never))
    }

    fn merger(&self, _: &str, _: &str) -> Option<Arc<dyn Merger>> {
        Some(Arc::new(Keeps(Arc::clone(&self.1))))
    }
}

/// The captured one deletes the rows whose price is 0, and adds to the price of the others, which is of itself here.
#[test]
fn is_handed_over_as_one() {
    run(async {
        for end in ["COMMIT", "ROLLBACK"] {
            let merged = Merged::default();
            let held = [row(1, "a", 0.0, "x"), row(2, "b", 2.0, "y"), row(3, "c", 3.0, "x")];
            let source = Merges(Memory::new(&held), Arc::clone(&merged));
            let mut client = Client::new(&serving([("db", open_to_all(source))]), &["db"]).await;
            let plan = plans::fixture("merge_same").to_string().replace("\"more\"", "\"items\"");
            let link = client.link(1, None);
            client.run(link, &serde_json::from_str(&plan).unwrap()).await.unwrap();
            assert!(merged.lock().unwrap().is_empty(), "before its COMMIT");
            client.end(link, end).await.unwrap();
            let expected = if end == "COMMIT" { vec![(0, 2, vec!["price".to_owned()], 1)] } else { vec![] };
            assert_eq!(*merged.lock().unwrap(), expected, "{end}");
        }
    });
}
