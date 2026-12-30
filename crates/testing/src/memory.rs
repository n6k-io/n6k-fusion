//! Tables held here, and a provider of them.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arrow::array::{Array, ArrayRef, AsArray, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema, SchemaRef};
use async_trait::async_trait;
use futures::{FutureExt, StreamExt};
use n6k_fusion_common::grants::VERBS;
use n6k_fusion_common::types::Columns;
use n6k_fusion_protocol::provider::{Error, GrantSpec, Provider, RpcSignature};
use n6k_fusion_scan::{
    Answer, Deleter, Expr, Inserter, Rpc, RpcFunction, Scanned, ScannedRows, Source, SourceTable, Updater,
    can_have_row_ids,
};

/// `(id, name, price, cat)`
pub type Row = (i64, Option<String>, Option<f64>, Option<String>);

pub const SECRET: &str = "TOPSECRET-7f3a";

pub fn row(id: i64, name: &str, price: f64, cat: &str) -> Row {
    (id, Some(name.to_owned()), Some(price), Some(cat.to_owned()))
}

pub fn items() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("price", DataType::Float64, true),
        Field::new("cat", DataType::Utf8, true),
    ]))
}

pub fn batch(rows: &[Row]) -> RecordBatch {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(rows.iter().map(|r| Some(r.0)).collect::<Int64Array>()),
        Arc::new(rows.iter().map(|r| r.1.as_deref()).collect::<StringArray>()),
        Arc::new(rows.iter().map(|r| r.2).collect::<Float64Array>()),
        Arc::new(rows.iter().map(|r| r.3.as_deref()).collect::<StringArray>()),
    ];
    RecordBatch::try_new(items(), columns).unwrap()
}

/// The rows of batches whose columns are those of `main.items`, whatever their names.
pub fn rows(batches: &[RecordBatch]) -> Vec<Row> {
    let text = |column: &ArrayRef, i: usize| {
        let column = arrow::compute::cast(column, &DataType::Utf8).unwrap();
        column.is_valid(i).then(|| column.as_string::<i32>().value(i).to_owned())
    };
    batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(|i| {
                let price = b.column(2).as_primitive::<Float64Type>();
                (
                    b.column(0).as_primitive::<Int64Type>().value(i),
                    text(b.column(1), i),
                    price.is_valid(i).then(|| price.value(i)),
                    text(b.column(3), i),
                )
            })
        })
        .collect()
}

/// `main.items`, which takes every write, and `main.hidden`, which holds `SECRET`. It has no transactions.
pub struct Memory {
    items: Rows,
    rpcs: Vec<Rpc>,
}

type Rows = Arc<Mutex<BTreeMap<i64, Row>>>;

impl Memory {
    pub fn new(rows: &[Row]) -> Self {
        let items = rows.iter().map(|row| (row.0, row.clone())).collect();
        Self { items: Arc::new(Mutex::new(items)), rpcs: Vec::new() }
    }

    /// By id.
    pub fn stored(&self) -> Vec<Row> {
        self.items.lock().unwrap().values().cloned().collect()
    }

    /// With `main.<name>()`, an RPC that returns rows of `main.items`.
    pub fn with_rpc(mut self, name: &str, function: Arc<dyn RpcFunction>) -> Self {
        let signature =
            RpcSignature { schema: "main".to_owned(), name: name.to_owned(), params: Vec::new(), comment: None };
        self.rpcs.push(Rpc { signature, function });
        self
    }

    fn writer(&self, schema: &str, table: &str) -> Option<Arc<Writer>> {
        (schema == "main" && table == "items").then(|| Arc::new(Writer(Arc::clone(&self.items))))
    }
}

/// What an `RpcFunction` gives, all at once.
pub fn answer(batches: Vec<RecordBatch>) -> Result<(SchemaRef, Answer), String> {
    Ok((items(), futures::stream::iter([Ok(batches)]).boxed()))
}

pub fn info(table: &str, schema: &SchemaRef, verbs: &[&str]) -> SourceTable {
    let columns = Columns::of_table(schema);
    SourceTable {
        schema: "main".to_owned(),
        name: table.to_owned(),
        row_ids: can_have_row_ids(&["id".to_owned()], &columns),
        columns,
        primary_keys: vec!["id".to_owned()],
        unique_keys: Vec::new(),
        verbs: verbs.iter().map(|verb| (*verb).to_owned()).collect(),
        reading_can_fail: false,
        comment: None,
    }
}

#[async_trait]
impl Source for Memory {
    fn tables(&self) -> Vec<SourceTable> {
        ["hidden", "items"].map(|table| info(table, &items(), &VERBS)).to_vec()
    }

    async fn scan(
        &self,
        schema: &str,
        table: &str,
        columns: &[String],
        _: &[Expr],
        _: Option<&Expr>,
    ) -> Result<ScannedRows, Error> {
        let held = match (schema, table) {
            ("main", "items") => batch(&self.stored()),
            ("main", "hidden") => batch(&[row(1, SECRET, 1.0, "x")]),
            _ => return Err(Error::invalid(format!("no table {schema}.{table}"))),
        };
        let wanted: Vec<usize> = columns.iter().map(|c| items().index_of(c).unwrap()).collect();
        Ok(vec![held.project(&wanted).unwrap()].into())
    }

    fn rpcs(&self) -> Vec<Rpc> {
        self.rpcs.clone()
    }

    fn inserter(&self, schema: &str, table: &str) -> Option<Arc<dyn Inserter>> {
        Some(self.writer(schema, table)?)
    }

    fn updater(&self, schema: &str, table: &str) -> Option<Arc<dyn Updater>> {
        Some(self.writer(schema, table)?)
    }

    fn deleter(&self, schema: &str, table: &str) -> Option<Arc<dyn Deleter>> {
        Some(self.writer(schema, table)?)
    }
}

/// `source`, every verb and RPC of which is granted.
pub fn open_to_all(source: impl Source) -> Arc<dyn Provider> {
    granted(source, everything())
}

pub fn everything() -> Vec<GrantSpec> {
    VERBS.into_iter().chain(["call"]).map(|verb| GrantSpec::everything(verb, None)).collect()
}

pub fn granted(source: impl Source, grants: Vec<GrantSpec>) -> Arc<dyn Provider> {
    let provider = Scanned::new(Arc::new(source));
    let set = provider.set_grants(grants).now_or_never().expect("a source's are set at once");
    assert_eq!(set.unwrap(), []);
    Arc::new(provider)
}

/// `rows` in `main.items`.
pub fn holding(rows: &[Row]) -> Arc<dyn Provider> {
    open_to_all(Memory::new(rows))
}

struct Writer(Rows);

impl Inserter for Writer {
    fn insert(&self, _: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        self.0.lock().unwrap().extend(rows(&batches).into_iter().map(|r| (r.0, r)));
        Ok(())
    }
}

impl Updater for Writer {
    fn update(&self, _: SchemaRef, batches: Vec<RecordBatch>, columns: Vec<String>) -> Result<(), String> {
        let mut held = self.0.lock().unwrap();
        for batch in &batches {
            let ids = batch.column(0).as_primitive::<Int64Type>();
            for (i, id) in ids.values().iter().enumerate() {
                let row = held.get_mut(id).ok_or("no such row")?;
                for column in &columns {
                    let value = arrow::compute::cast(batch.column_by_name(column).unwrap(), &DataType::Utf8);
                    let value = value.map_err(|e| e.to_string())?;
                    let text = value.is_valid(i).then(|| value.as_string::<i32>().value(i).to_owned());
                    match column.as_str() {
                        "name" => row.1 = text,
                        "price" => row.2 = text.map(|t| t.parse().unwrap()),
                        "cat" => row.3 = text,
                        other => return Err(format!("no column {other}")),
                    }
                }
            }
        }
        Ok(())
    }
}

impl Deleter for Writer {
    fn delete(&self, _: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        let mut held = self.0.lock().unwrap();
        for batch in &batches {
            for id in batch.column(0).as_primitive::<Int64Type>().values() {
                held.remove(id).ok_or("no such row")?;
            }
        }
        Ok(())
    }
}
