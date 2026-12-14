use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("table {schema}.{name} is already registered")]
    Duplicate { schema: String, name: String },
}

/// Called once per query that reads the table; blocking.
pub trait Source: Send + Sync {
    fn batches(&self) -> Result<Vec<RecordBatch>, String>;
}

pub struct Table {
    pub schema_ipc: Vec<u8>,
    pub schema: SchemaRef,
    pub primary_keys: Vec<String>,
    pub source: Arc<dyn Source>,
}

#[derive(Default)]
pub struct Catalog {
    tables: BTreeMap<(String, String), Table>,
}

impl Catalog {
    pub fn add_table(&mut self, schema: &str, name: &str, table: Table) -> Result<(), CatalogError> {
        let key = (schema.to_owned(), name.to_owned());
        if self.tables.contains_key(&key) {
            return Err(CatalogError::Duplicate {
                schema: schema.to_owned(),
                name: name.to_owned(),
            });
        }
        self.tables.insert(key, table);
        Ok(())
    }

    pub fn table(&self, schema: &str, name: &str) -> Option<&Table> {
        self.tables.get(&(schema.to_owned(), name.to_owned()))
    }

    pub fn tables(&self) -> impl Iterator<Item = (&str, &str, &Table)> {
        self.tables.iter().map(|((s, n), t)| (s.as_str(), n.as_str(), t))
    }

    pub fn schemas(&self) -> Vec<&str> {
        let mut schemas: Vec<&str> = self.tables.keys().map(|(s, _)| s.as_str()).collect();
        schemas.dedup();
        if schemas.is_empty() {
            schemas.push("main");
        }
        schemas
    }
}
