//! Databases whose tables are held here. They have no transactions, as those of Python tables do not.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema, SchemaRef};
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::logical_plan::table_scan;
use datafusion::logical_expr::{Expr, LogicalPlan};
use futures::StreamExt;
use n6k_fusion_core::database::{Answer, Deleter, Grant, Inserter, Rpc, RpcFunction, TableInfo, Updater};
use n6k_fusion_core::functions;
use n6k_fusion_core::memory::RowReservation;
use n6k_fusion_core::store::{ScannedRows, Store};
use n6k_fusion_core::types::Type;
use n6k_fusion_core::write::{self, Action, Plan, Source, Write};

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
        let column = datafusion::arrow::compute::cast(column, &DataType::Utf8).unwrap();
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

/// What an `RpcFunction` gives, all at once.
pub fn answer(batches: Vec<RecordBatch>) -> Result<(SchemaRef, Answer), String> {
    Ok((items(), futures::stream::iter([Ok(batches)]).boxed()))
}

pub fn scan_of_items() -> LogicalPlan {
    table_scan(Some("main.items"), &items(), None).unwrap().build().unwrap()
}

pub fn insert_into_items(rows: &[Row]) -> Plan {
    let columns = items().fields().iter().map(|f| f.name().clone()).collect();
    Plan::Write(Box::new(Write {
        schema: "main".to_owned(),
        table: "items".to_owned(),
        continues: false,
        more: false,
        action: Action::Insert(columns),
        condition: None,
        source: Some(Source::Rows(write::Rows::new(items(), vec![batch(rows)], RowReservation::default()))),
        returning: false,
        select: Grant::All,
        update: Grant::All,
        delete: Grant::All,
        insert_check: Grant::All,
        update_check: Grant::All,
    }))
}

type Rows = Arc<Mutex<BTreeMap<i64, Row>>>;

/// `main.items`, which takes every write, and `main.hidden`, which holds `SECRET`.
pub struct Memory {
    items: Rows,
    rpcs: Vec<(String, Arc<Rpc>)>,
}

impl Memory {
    pub fn new(rows: &[Row]) -> Self {
        let items = rows.iter().map(|r| (r.0, r.clone())).collect();
        Self { items: Arc::new(Mutex::new(items)), rpcs: Vec::new() }
    }

    /// With `main.<name>()`, an RPC that returns rows of `main.items`.
    pub fn with_rpc(mut self, name: &str, function: Arc<dyn RpcFunction>) -> Self {
        self.rpcs.push((name.to_owned(), Arc::new(Rpc { params: Vec::new(), function })));
        self
    }

    pub fn stored(&self) -> Vec<Row> {
        self.items.lock().unwrap().values().cloned().collect()
    }

    fn writer(&self, schema: &str, table: &str) -> Option<Arc<Writer>> {
        (schema == "main" && table == "items").then(|| Arc::new(Writer(Arc::clone(&self.items))))
    }
}

pub fn info(table: &str, schema: &SchemaRef, verbs: &[&'static str]) -> TableInfo {
    TableInfo {
        schema: "main".to_owned(),
        name: table.to_owned(),
        arrow_schema: Arc::clone(schema),
        schema_ipc: std::mem::take(StreamWriter::try_new(Vec::new(), schema).unwrap().get_mut()),
        primary_keys: vec!["id".to_owned()],
        unique_keys: Vec::new(),
        row_ids: true,
        verbs: verbs.to_vec(),
    }
}

#[async_trait]
impl Store for Memory {
    fn tables(&self) -> Vec<TableInfo> {
        ["hidden", "items"].map(|table| info(table, &items(), &["select", "insert", "update", "delete"])).to_vec()
    }

    async fn scan(&self, schema: &str, table: &str, columns: &[String], _: &[Expr]) -> Result<ScannedRows> {
        let held = match (schema, table) {
            ("main", "items") => batch(&self.stored()),
            ("main", "hidden") => batch(&[row(1, SECRET, 1.0, "x")]),
            _ => return Err(DataFusionError::Plan(format!("no table {schema}.{table}"))),
        };
        let wanted: Vec<usize> = columns.iter().map(|c| items().index_of(c).unwrap()).collect();
        Ok(vec![held.project(&wanted)?].into())
    }

    fn rpcs(&self) -> Vec<(String, String, Arc<Rpc>)> {
        self.rpcs.iter().map(|(name, rpc)| ("main".to_owned(), name.clone(), Arc::clone(rpc))).collect()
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

    fn has_function(&self, name: &str, args: &[Type]) -> bool {
        functions::has_function(name, args)
    }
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
                    let value =
                        datafusion::arrow::compute::cast(batch.column_by_name(column).unwrap(), &DataType::Utf8);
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
