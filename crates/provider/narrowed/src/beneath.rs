//! The provider beneath, by way of the transaction begun on it, as `scan` reads a source: its tables are read through
//! `Granted` where it takes it, and the rows a write works out here are sent to it by their keys.

use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_common::types::Columns;
use n6k_fusion_protocol::extension::Verb;
use n6k_fusion_protocol::provider::{
    Change, Declared, Error, ErrorKind, ROW_ID, Rows as Batches, Source as Given, Table, Transaction, Write, Written,
};
use n6k_fusion_protocol::substrait::proto::extensions::SimpleExtensionDeclaration;
use n6k_fusion_protocol::substrait::proto::extensions::simple_extension_declaration::{ExtensionFunction, MappingType};
use n6k_fusion_protocol::substrait::proto::{self, Expression, PlanRel, RelRoot, plan_rel};
use n6k_fusion_scan::{Deleter, Expr, Inserter, Merger, Rows, ScannedRows, Source, SourceTable, Updater};
use serde_json::json;
use tokio::runtime::Handle;
use tokio::sync::Mutex;

use crate::condition::{Condition, columns_of, passed, read};

/// The transaction begun beneath.
pub type Shared = Arc<Mutex<Box<dyn Transaction>>>;

pub struct Beneath {
    pub on: Shared,
    /// Its tables, as it serves them.
    pub tables: Vec<Table>,
    /// It applies a `Granted`.
    pub granted: bool,
    pub runtime: Handle,
    /// The table a write is worked out of here, and whether that names its row id, which it then has.
    pub written: Option<(String, String, bool)>,
}

/// Its columns, its row id too where `row_id`, and the key its rows are written by: its primary key, or its row id.
fn keyed(table: &Table, row_id: bool) -> (Columns, Vec<String>) {
    let row_id = row_id && table.row_ids;
    let columns = columns_of(table);
    let columns = Columns::new(columns.iter().filter(|column| row_id || column.name != ROW_ID).cloned().collect());
    let key = match &table.primary_keys[..] {
        [] if row_id => vec![ROW_ID.to_owned()],
        own => own.to_vec(),
    };
    (columns, key)
}

impl Beneath {
    fn table(&self, schema: &str, name: &str) -> Result<&Table, Error> {
        let table = self.tables.iter().find(|table| table.schema == schema && table.name == name);
        table.ok_or_else(|| Error::refused(format!("the table {:?}", [schema, name])))
    }

    /// Whether it has `table`'s row id as a column.
    fn row_id(&self, table: &Table) -> bool {
        match &self.written {
            Some((schema, name, row_id)) if (schema, name) == (&table.schema, &table.name) => *row_id,
            _ => table.row_ids,
        }
    }

    fn hook(&self, schema: &str, table: &str, verb: &str) -> Option<Arc<Hook>> {
        let table = self.table(schema, table).ok()?;
        let (on, row_id, runtime) = (Arc::clone(&self.on), self.row_id(table), self.runtime.clone());
        table.verbs.iter().any(|of| of == verb).then(|| Arc::new(Hook { on, table: table.clone(), row_id, runtime }))
    }
}

/// Of a plan of one relation.
fn plan(input: proto::Rel, names: Vec<String>, declared: Vec<Declared>) -> proto::Plan {
    let root = plan_rel::RelType::Root(RelRoot { input: Some(input), names });
    proto::Plan { relations: vec![PlanRel { rel_type: Some(root) }], extensions: declared, ..proto::Plan::default() }
}

#[async_trait]
impl Source for Beneath {
    fn tables(&self) -> Vec<SourceTable> {
        let table = |table: &Table| {
            let (columns, primary_keys) = keyed(table, self.row_id(table));
            SourceTable {
                schema: table.schema.clone(),
                name: table.name.clone(),
                columns,
                primary_keys,
                unique_keys: table.unique_keys.clone(),
                row_ids: false,
                verbs: table.verbs.clone(),
                reading_can_fail: table.reading_can_fail,
            }
        };
        self.tables.iter().map(table).collect()
    }

    async fn scan(
        &self,
        schema: &str,
        name: &str,
        columns: &[String],
        _: &[Expr],
        visible: Option<&Expr>,
    ) -> Result<ScannedRows, Error> {
        let table = self.table(schema, name)?;
        let row_id = columns.iter().any(|name| name == ROW_ID);
        let all = columns_of(table);
        let all = Columns::new(all.iter().filter(|column| row_id || column.name != ROW_ID).cloned().collect());
        let place = |wanted: &String| all.iter().position(|column| column.name == *wanted);
        let places = columns.iter().map(place).collect::<Option<Vec<_>>>();
        let places = places.ok_or_else(|| Error::new(ErrorKind::Internal, "a column that is not there"))?;
        let names = vec![schema.to_owned(), name.to_owned()];
        let mut declared = Vec::new();
        let whole = match visible.filter(|_| table.reading_can_fail) {
            None => read(names, &all),
            Some(visible) => {
                let condition = Condition::new(visible, table, &mut declared).filter(|_| self.granted);
                let condition = condition.ok_or_else(|| {
                    Error::not_implemented(format!("the grant of {schema}.{name} cannot be applied where it is kept"))
                })?;
                let proto::Rel { rel_type: Some(proto::rel::RelType::Read(of)), .. } = read(names, &all) else {
                    unreachable!("a read")
                };
                condition.over(&of)?
            }
        };
        let picked = crate::condition::select(whole, all.iter().count(), &places);
        let rows = self.on.lock().await.read(plan(picked, columns.to_vec(), declared)).await?;
        // As its columns are served: `scan` holds them to that.
        let wanted =
            Columns::new(places.iter().map(|at| all.iter().nth(*at).cloned().expect("a place of it")).collect());
        let fitted = rows.batches.map(move |batch| Ok(wanted.fit(&batch?)?));
        Ok(ScannedRows::Stream(fitted.boxed()))
    }

    fn inserter(&self, schema: &str, table: &str) -> Option<Arc<dyn Inserter>> {
        Some(self.hook(schema, table, "insert")?)
    }

    fn updater(&self, schema: &str, table: &str) -> Option<Arc<dyn Updater>> {
        Some(self.hook(schema, table, "update")?)
    }

    fn deleter(&self, schema: &str, table: &str) -> Option<Arc<dyn Deleter>> {
        Some(self.hook(schema, table, "delete")?)
    }

    fn merger(&self, schema: &str, table: &str) -> Option<Arc<dyn Merger>> {
        let hook = self.hook(schema, table, "update")?;
        Some(hook)
    }
}

/// What a statement worked out here writes to one table beneath, as writes of rows by their keys.
struct Hook {
    on: Shared,
    table: Table,
    /// It has its row id as a column.
    row_id: bool,
    runtime: Handle,
}

const EQUAL: u32 = 1;
const AND: u32 = 2;

fn declared() -> Vec<Declared> {
    [(EQUAL, "equal"), (AND, "and")]
        .map(|(anchor, name)| SimpleExtensionDeclaration {
            mapping_type: Some(MappingType::ExtensionFunction(ExtensionFunction {
                extension_urn_reference: u32::MAX,
                function_anchor: anchor,
                name: name.to_owned(),
            })),
        })
        .into()
}

fn call(anchor: u32, arguments: Vec<Expression>) -> Expression {
    let arguments: Vec<_> = arguments.into_iter().map(|value| json!({ "value": value })).collect();
    let call = json!({ "scalarFunction": {
        "functionReference": anchor,
        "outputType": { "bool": { "nullability": "NULLABILITY_NULLABLE" } },
        "arguments": arguments,
    } });
    serde_json::from_value(call).expect("a call")
}

impl Hook {
    /// Its columns, as a write names them.
    fn columns(&self) -> Vec<String> {
        keyed(&self.table, self.row_id).0.iter().map(|column| column.name.clone()).collect()
    }

    fn key(&self) -> Vec<String> {
        keyed(&self.table, self.row_id).1
    }

    fn write(&self, verb: Verb, source: &SchemaRef) -> Write {
        Write {
            catalog: None,
            schema: self.table.schema.clone(),
            table: self.table.name.clone(),
            verb,
            merge: false,
            on_conflict: 0,
            target_columns: self.columns(),
            source_width: source.fields().len(),
            condition: None,
            set_columns: Vec::new(),
            values: Vec::new(),
            returning: Vec::new(),
            returning_types: Vec::new(),
            actions: Vec::new(),
        }
    }

    /// That the first `keys` of the rows given are the table's primary key.
    fn matched(&self, keys: usize) -> Result<Expression, String> {
        let columns = self.columns();
        let width = columns.len();
        let key = |(i, name): (usize, &String)| {
            let at = columns.iter().position(|column| column == name).ok_or("a key that is not a column")?;
            Ok::<_, String>(call(EQUAL, vec![passed(at), passed(width + i)]))
        };
        let each = self.key().iter().take(keys).enumerate().map(key).collect::<Result<Vec<_>, _>>()?;
        if each.is_empty() {
            return Err(format!("{}.{} has no primary key to write its rows by", self.table.schema, self.table.name));
        }
        Ok(if each.len() == 1 { each.into_iter().next().expect("one") } else { call(AND, each) })
    }

    /// A row id is the provider's own to give.
    fn insert_of(&self, (schema, batches): Held) -> Result<Change, String> {
        let kept: Vec<usize> = (0..schema.fields().len()).filter(|at| schema.field(*at).name() != ROW_ID).collect();
        let schema = Arc::new(schema.project(&kept).map_err(|e| e.to_string())?);
        let batches = batches.iter().map(|batch| batch.project(&kept).map_err(|e| e.to_string()));
        let batches = batches.collect::<Result<Vec<_>, _>>()?;
        let mut write = self.write(Verb::Insert, &schema);
        write.target_columns = Vec::new();
        write.set_columns = schema.fields().iter().map(|field| field.name().clone()).collect();
        Ok(change(write, (schema, batches)))
    }

    fn update_of(&self, (schema, batches): Held, set: Vec<String>) -> Result<Change, String> {
        let keys = schema.fields().len() - set.len();
        let mut write = self.write(Verb::Update, &schema);
        let width = write.target_columns.len();
        write.condition = Some(self.matched(keys)?);
        write.values = (0..set.len()).map(|i| passed(width + keys + i)).collect();
        write.set_columns = set;
        Ok(change(write, (schema, batches)))
    }

    fn delete_of(&self, (schema, batches): Held) -> Result<Change, String> {
        let mut write = self.write(Verb::Delete, &schema);
        write.condition = Some(self.matched(schema.fields().len())?);
        Ok(change(write, (schema, batches)))
    }

    /// Of one statement, in turn.
    fn send(&self, mut changes: Vec<Change>) -> Result<(), String> {
        let last = changes.len().saturating_sub(1);
        for (i, change) in changes.iter_mut().enumerate() {
            (change.continues, change.more) = (i > 0, i < last);
        }
        let on = Arc::clone(&self.on);
        self.runtime.block_on(async move {
            let mut on = on.lock().await;
            for change in changes {
                match on.write(change).await.map_err(|error| error.message)? {
                    Written::Rows(rows) => drop(rows.batches.try_collect::<Vec<_>>().await),
                    Written::Count(_) => {}
                }
            }
            Ok(())
        })
    }
}

/// Rows, and what they are of.
type Held = (SchemaRef, Vec<RecordBatch>);

fn change(write: Write, (schema, batches): Held) -> Change {
    let given = Batches { schema, batches: futures::stream::iter(batches.into_iter().map(Ok)).boxed() };
    // The changes of one statement are sent as one, which declares what any of them calls.
    Change { write, declared: declared(), source: Some(Given::Rows(given)), continues: false, more: false }
}

impl Inserter for Hook {
    fn insert(&self, schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        self.send(vec![self.insert_of((schema, batches))?])
    }
}

impl Updater for Hook {
    fn update(&self, rows: SchemaRef, batches: Vec<RecordBatch>, columns: Vec<String>) -> Result<(), String> {
        self.send(vec![self.update_of((rows, batches), columns)?])
    }
}

impl Deleter for Hook {
    fn delete(&self, keys: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        self.send(vec![self.delete_of((keys, batches))?])
    }
}

impl Merger for Hook {
    fn merge(&self, inserts: Rows, updates: Rows, columns: Vec<String>, deletes: Rows) -> Result<(), String> {
        let held = |rows: Rows| (rows.schema, rows.batches);
        let has = |rows: &Rows| rows.batches.iter().any(|batch| batch.num_rows() > 0);
        let mut changes = Vec::new();
        if has(&deletes) {
            changes.push(self.delete_of(held(deletes))?);
        }
        if has(&updates) {
            changes.push(self.update_of(held(updates), columns)?);
        }
        if has(&inserts) {
            changes.push(self.insert_of(held(inserts))?);
        }
        if changes.is_empty() {
            return Ok(());
        }
        self.send(changes)
    }
}
