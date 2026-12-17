//! What a database is handed for each plan a real client sent, and what the host is told of it, against
//! `tests/fixtures/recorded.txt`. `N6K_FUSION_RECORD=1` writes that file anew.

use std::fmt::Write as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::Result;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use n6k_fusion_core::database::{Commits, Database, TableInfo};
use n6k_fusion_core::memory::ServerMemory;
use n6k_fusion_core::transaction::Transaction;
use n6k_fusion_core::write::{Action, Output, Plan, Source, Then, Write};
use n6k_fusion_crossing::event::{Events, Kind};
use n6k_fusion_crossing::served::Served;
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{batch, info, items, row};
use n6k_fusion_testing::plans::{self, Functions, WIDTH, cast, field, fixture, literal, nullable_type};
use n6k_fusion_testing::{run, serving_by};
use serde_json::{Value as Json, json};
use tokio::time::timeout;

const ITEMS: &[&str] = &["db", "main", "items"];
const VERBS: &[&str] = &["select", "insert", "update", "delete"];

#[derive(Default)]
struct Recorder {
    handed: Mutex<Vec<String>>,
}

struct Nothing;

#[async_trait]
impl Transaction for Nothing {
    async fn commit(&self) -> Result<()> {
        Ok(())
    }
}

fn orders() -> SchemaRef {
    let field = |name| Field::new(name, DataType::Int64, true);
    Arc::new(Schema::new(["oid", "item_id", "qty"].map(field).to_vec()))
}

fn kinds() -> SchemaRef {
    let micros = TimeUnit::Microsecond;
    Arc::new(Schema::new(vec![
        Field::new("hour", DataType::Time64(micros), true),
        Field::new("seen", DataType::Timestamp(micros, None), true),
        Field::new("due", DataType::Timestamp(micros, Some("UTC".into())), true),
        Field::new("bytes", DataType::Binary, true),
    ]))
}

fn assignments(set: &[(String, Expr)]) -> String {
    set.iter().map(|(column, value)| format!("{column} = {value}")).collect::<Vec<_>>().join(", ")
}

fn written(write: &Write) -> String {
    let mut text = format!("write {}, returning: {}\n", write.name(), write.returning);
    let condition = |c: &Option<Expr>| c.as_ref().map_or("always".to_owned(), ToString::to_string);
    let _ = writeln!(text, "where {}", condition(&write.condition));
    match &write.action {
        Action::Insert(columns) => drop(writeln!(text, "insert {columns:?}")),
        Action::Update(set) => drop(writeln!(text, "update {}", assignments(set))),
        Action::Delete => drop(writeln!(text, "delete")),
        Action::Merge(whens) => {
            for when in whens {
                let then = match &when.then {
                    Then::Insert(set) => format!("insert {}", assignments(set)),
                    Then::Update(set) => format!("update {}", assignments(set)),
                    Then::Delete => "delete".to_owned(),
                    Then::Nothing => "nothing".to_owned(),
                };
                let _ = writeln!(text, "when {:?} and {} then {then}", when.matched, condition(&when.condition));
            }
        }
    }
    match &write.source {
        None => {}
        Some(Source::Plan(plan)) => drop(writeln!(text, "from {}", plan.display_indent_schema())),
        Some(Source::Rows(rows)) => drop(writeln!(text, "from {} rows of {}", rows.count(), rows.schema)),
    }
    text
}

#[async_trait]
impl Database for Recorder {
    fn tables(&self) -> Vec<TableInfo> {
        let tables = [("items", items()), ("more", items()), ("orders", orders()), ("kinds", kinds())];
        tables.iter().map(|(name, schema)| info(name, schema, VERBS)).collect()
    }

    fn can_run(&self, _: &LogicalPlan) -> bool {
        true
    }

    fn commits(&self) -> Commits {
        Commits::Transactions
    }

    async fn begin(&self, _: bool) -> Result<Arc<dyn Transaction>> {
        Ok(Arc::new(Nothing))
    }

    async fn execute(&self, _: Arc<dyn Transaction>, plan: Plan) -> Result<Output> {
        let (text, schema) = match &plan {
            Plan::Read(plan) => {
                (format!("read {}\n", plan.display_indent_schema()), Some(plan.schema().as_arrow().clone()))
            }
            Plan::Write(write) => (written(write), None),
        };
        self.handed.lock().unwrap().push(text);
        let Some(schema) = schema.map(Arc::new) else {
            return Ok(Output::Count(0));
        };
        let none = futures::stream::iter([Ok(RecordBatch::new_empty(Arc::clone(&schema)))]);
        Ok(Output::Rows(Box::pin(RecordBatchStreamAdapter::new(schema, none))))
    }

    fn has_function(&self, _: &str, _: &[String]) -> bool {
        true
    }
}

fn read_of_kinds(columns: &[usize]) -> Json {
    let types = ["time", "timestamp", "timestampTz", "binary"].map(nullable_type);
    let items: Vec<Json> = columns.iter().map(|i| json!({ "field": i })).collect();
    json!({ "read": {
        "baseSchema": {
            "names": ["hour", "seen", "due", "bytes"],
            "struct": { "types": types, "nullability": "NULLABILITY_REQUIRED" }
        },
        "projection": { "select": { "structItems": items } },
        "namedTable": { "names": ["db", "main", "kinds"] },
    } })
}

/// Plans with what no captured one has.
fn others() -> Vec<(&'static str, Json)> {
    let distinct = |sorts: Json| {
        json!({ "extensionSingle": {
            "input": plans::table(ITEMS),
            "detail": { "@type": "type.googleapis.com/crossing.DistinctOn", "targets": [field(3)], "sorts": sorts }
        } })
    };
    let by_id = json!([{ "expr": field(0), "direction": "SORT_DIRECTION_DESC_NULLS_LAST" }]);
    let mut functions = Functions::default();
    let bytes = cast(literal("string", "a\\x00\\xFF"), "binary");
    let is_bytes = functions.call("equal", "bool", &[field(3), bytes]);
    let of_bytes = plans::query(plans::filter(read_of_kinds(&[0, 1, 2, 3]), is_bytes), 4);
    let null = json!({ "literal": { "null": { "userDefined": { "typeParameters": [{ "string": "\"NULL\"" }] } } } });
    let mut row_ids = plans::table(ITEMS);
    row_ids["read"]["projection"] = json!({ "select": { "structItems": [{ "field": 4 }, { "field": 0 }] } });
    vec![
        ("distinct_on", plans::query(distinct(json!([])), WIDTH)),
        ("distinct_on_sorted", plans::query(distinct(by_id), WIDTH)),
        ("old_types", functions.declared_in(of_bytes)),
        ("untyped_null", plans::query(plans::select(plans::table(ITEMS), WIDTH, &[field(0), null]), 2)),
        ("row_ids", plans::query(row_ids, 2)),
    ]
}

async fn recorded(name: &str, plan: &Json) -> String {
    let (events, mut told) = Events::new();
    let recorder = Arc::new(Recorder::default());
    let served =
        serving_by(Served::within(ServerMemory::default(), None, events), [("db", Arc::clone(&recorder) as _)]);
    let mut client = Client::new(&served, &["db"]).await;
    let link = client.link(1, None);
    let outcome = if plan.to_string().contains("crossing.Seam") {
        client.insert(link, "", &batch(&[row(9, "n", 1.5, "x")])).await
    } else {
        client.run(link, plan).await.map(drop)
    };
    let mut text = format!("== {name}: {outcome:?}\n");
    loop {
        let event = timeout(Duration::from_secs(5), told.recv()).await.expect("no event").unwrap();
        if event.kind == Kind::Statement {
            let _ = writeln!(text, "{:?} of {}", event.verb, event.tables.join(", "));
            break;
        }
    }
    text + &recorder.handed.lock().unwrap().concat()
}

#[test]
fn what_a_database_is_handed() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../tests/fixtures/recorded.txt");
    let names = [
        "agg",
        "cte",
        "delete",
        "delete_using_same",
        "in_like_case",
        "insert",
        "join",
        "limit_sort",
        "merge_same",
        "near_join",
        "project_filter",
        "scan",
        "union",
        "update",
        "update_from_same",
        "window",
    ];
    let captured = names.iter().map(|name| (*name, fixture(name)));
    let all = run(async {
        let mut all = String::new();
        for (name, plan) in captured.chain(others()) {
            all += &recorded(name, &plan).await;
        }
        all
    });
    if std::env::var_os("N6K_FUSION_RECORD").is_some() {
        std::fs::write(path, &all).unwrap();
    }
    let expected = std::fs::read_to_string(path).unwrap();
    for (now, before) in all.split("== ").zip(expected.split("== ")) {
        assert_eq!(now, before);
    }
    assert_eq!(all.len(), expected.len());
}
