//! SECURITY.md: no unbounded memory.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::StreamExt;
use n6k_fusion_core::database::{Commits, Database, TableInfo};
use n6k_fusion_core::functions;
use n6k_fusion_core::memory::ServerMemory;
use n6k_fusion_core::transaction::Transaction;
use n6k_fusion_core::write::{Output, Plan};
use n6k_fusion_crossing::frame::FT_LINK_CLOSE;
use n6k_fusion_crossing::served::Served;
use n6k_fusion_testing::client::{self, Client};
use n6k_fusion_testing::memory::{Memory, Row, batch, info, items, row};
use n6k_fusion_testing::plans::{self, Functions, WIDTH, a, captured, field};
use n6k_fusion_testing::{run, serving_within};
use serde_json::{Value as Json, json};

const MB: usize = 1 << 20;
const BATCHES: i64 = 64;
const ROWS: i64 = 1024;

/// `main.items`, 64 MB of it, made as it is read.
struct Large;

struct Nothing;

#[async_trait]
impl Transaction for Nothing {
    async fn commit(&self) -> Result<()> {
        Ok(())
    }
}

fn wide(id: i64) -> Row {
    row(id, &format!("{id:01024}"), 1.0, "x")
}

#[async_trait]
impl Database for Large {
    fn tables(&self) -> Vec<TableInfo> {
        vec![info("items", &items(), &["select"])]
    }

    fn can_run(&self, read: &LogicalPlan) -> bool {
        matches!(read, LogicalPlan::TableScan(_))
    }

    fn commits(&self) -> Commits {
        Commits::Transactions
    }

    async fn begin(&self, _: bool) -> Result<Arc<dyn Transaction>> {
        Ok(Arc::new(Nothing))
    }

    async fn execute(&self, _: Arc<dyn Transaction>, plan: Plan) -> Result<Output> {
        let Plan::Read(LogicalPlan::TableScan(scan)) = plan else {
            return Err(DataFusionError::Internal("more than a scan".to_owned()));
        };
        let schema = Arc::new(scan.projected_schema.as_arrow().clone());
        let names: Vec<usize> = schema.fields().iter().map(|f| items().index_of(f.name()).unwrap()).collect();
        let batches = futures::stream::iter(0..BATCHES).map(move |n| {
            let rows: Vec<Row> = (n * ROWS..(n + 1) * ROWS).map(wide).collect();
            Ok(batch(&rows).project(&names)?)
        });
        Ok(Output::Rows(Box::pin(RecordBatchStreamAdapter::new(schema, batches))))
    }

    fn has_function(&self, name: &str, args: &[String]) -> bool {
        functions::has_function(name, args)
    }
}

const ITEMS: &[&str] = &["db", "main", "items"];

/// Each client may use 16 MB.
fn large() -> Arc<Served> {
    serving_within(ServerMemory::new(1024 * MB, 16 * MB), [("db", Arc::new(Large) as _)])
}

/// Soon, nothing is counted any more.
async fn given_back(served: &Served) {
    for _ in 0..200 {
        if served.memory.used() == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{} bytes are still counted", served.memory.used());
}

async fn is_refused(plan: &Json) {
    let served = large();
    let mut client = Client::new(&served, &["db"]).await;
    let error = client.with_patience(60).alone(1, plan).await.map(drop).unwrap_err();
    assert!(error.contains("16 MB") || error.contains("out of memory"), "{error}");
    given_back(&served).await;
    client.still_answers().await;
}

/// 64 MB pass through 16.
#[test]
fn read_larger_than_the_limit_is_served() {
    run(async {
        let served = large();
        let mut client = Client::new(&served, &["db"]).await;
        let rows = client.with_patience(60).alone(1, &plans::all_of(ITEMS)).await.unwrap();
        assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), (BATCHES * ROWS) as usize);
        given_back(&served).await;
    });
}

#[test]
fn sort_over_the_limit_is_refused() {
    let sorts = json!([{ "expr": field(1), "direction": "SORT_DIRECTION_DESC_NULLS_LAST" }]);
    run(async move {
        is_refused(&plans::query(json!({ "sort": { "input": plans::table(ITEMS), "sorts": sorts } }), WIDTH)).await
    });
}

#[test]
fn join_over_the_limit_is_refused() {
    run(async {
        let mut functions = Functions::default();
        let on = functions.call("equal", "bool", &[field(1), field(WIDTH + 1)]);
        let (left, right) = (plans::table(ITEMS), plans::table(ITEMS));
        let join = json!({ "join": { "left": left, "right": right, "expression": on, "type": "JOIN_TYPE_INNER" } });
        is_refused(&functions.declared_in(plans::query(join, 2 * WIDTH))).await;
    });
}

#[test]
fn aggregate_over_the_limit_is_refused() {
    run(async {
        let mut functions = Functions::default();
        let count = plans::aggregate(plans::table(ITEMS), functions.anchor("count"), "i64", field(0));
        let mut by_name = count;
        by_name["aggregate"]["groupingExpressions"] = json!([field(1)]);
        by_name["aggregate"]["groupings"] = json!([{ "expressionReferences": [0], "groupingExpressions": [field(1)] }]);
        is_refused(&functions.declared_in(plans::query(by_name, 2))).await;
    });
}

/// `max(name) OVER ()`
#[test]
fn window_over_the_limit_is_refused() {
    run(async {
        let mut functions = Functions::default();
        let window = json!({ "windowFunction": {
            "functionReference": functions.anchor("max"),
            "arguments": [{ "value": field(1) }],
            "boundsType": "BOUNDS_TYPE_ROWS",
            "lowerBound": { "unbounded": {} },
            "upperBound": { "unbounded": {} },
            "outputType": a("string"),
            "invocation": "AGGREGATION_INVOCATION_ALL",
        } });
        let rows = plans::select(plans::table(ITEMS), WIDTH, &[window]);
        is_refused(&functions.declared_in(plans::query(rows, 1))).await;
    });
}

#[test]
fn plan_that_takes_too_much_to_read_is_refused() {
    run(async {
        let served = large();
        let mut client = Client::new(&served, &["db"]).await;
        let link = client.link(1, None);
        client.control(link, &format!("PLAN\n1\n1\n0\n{{\"relations\":[{}[]]}}", "[],".repeat(MB / 2)));
        let error = client.reply(link).await.unwrap_err();
        assert!(error.contains("16 MB"), "{error}");
        given_back(&served).await;
    });
}

// Into a database that holds what it is given until COMMIT

/// `mb` of rows.
fn rows(mb: i64, from: i64) -> Vec<Row> {
    (from..from + mb * ROWS).map(wide).collect()
}

fn holding(server: usize, client: usize) -> (Arc<Memory>, Arc<Served>) {
    let memory = Arc::new(Memory::new(&[]));
    (Arc::clone(&memory), serving_within(ServerMemory::new(server * MB, client * MB), [("db", memory as _)]))
}

#[test]
fn insert_over_the_limit_saves_nothing() {
    run(async {
        let (memory, served) = holding(1024, 16);
        let mut client = Client::new(&served, &["db"]).await;
        let link = client.link(1, None);
        client.control(link, &format!("PLAN\n0\n1\n0\n{}", captured("insert", &[])));
        let mut writer = StreamWriter::try_new(Vec::new(), &items()).unwrap();
        let mut sent = 0;
        let error = loop {
            assert!(sent < 8, "32 MB were taken");
            writer.write(&batch(&rows(4, sent * 4 * ROWS))).unwrap();
            let arrow = std::mem::take(writer.get_mut());
            client.data(link, client::ROWS, true, &client::payload("0 0 0 0", &arrow));
            sent += 1;
            tokio::time::sleep(Duration::from_millis(20)).await;
            if let Some((header, _)) = client.answered()
                && let Some(error) = header.str("exception_message")
            {
                break error.to_owned();
            }
        };
        assert!(error.contains("16 MB") && error.contains("fewer rows"), "{error}");
        given_back(&served).await;
        assert!(memory.stored().is_empty());
    });
}

#[test]
fn rows_held_for_commit_are_counted_until_the_transaction_ends() {
    run(async {
        for end in ["COMMIT", "ROLLBACK", "disconnect"] {
            let (memory, served) = holding(1024, 64);
            let mut client = Client::new(&served, &["db"]).await;
            let link = client.link(1, None);
            client.insert(link, "", &batch(&rows(4, 0))).await.unwrap();
            assert!((4 * MB..12 * MB).contains(&served.memory.used()), "{} bytes", served.memory.used());
            if end == "disconnect" {
                drop(client);
            } else {
                client.end(link, end).await.unwrap();
                client.on(FT_LINK_CLOSE, link, Vec::new());
            }
            given_back(&served).await;
            assert_eq!(memory.stored().len(), if end == "COMMIT" { 4 * ROWS as usize } else { 0 });
        }
    });
}

/// Two clients of 16 MB share 20.
#[test]
fn clients_do_not_use_each_others_memory_but_share_the_servers() {
    run(async {
        let (_, served) = holding(20, 16);
        let (mut ann, mut bob) = (Client::new(&served, &["db"]).await, Client::new(&served, &["db"]).await);
        let held = [ann.link(1, None), ann.link(1, None)];
        for link in held {
            ann.insert(link, "", &batch(&rows(5, 0))).await.unwrap();
        }
        let more = ann.link(1, None);
        let error = ann.insert(more, "", &batch(&rows(7, 0))).await.unwrap_err();
        assert!(error.contains("one client"), "{error}");

        let of_bob = bob.link(1, None);
        bob.insert(of_bob, "", &batch(&rows(5, 10_000))).await.unwrap();
        let more = bob.link(1, None);
        let error = bob.insert(more, "", &batch(&rows(5, 20_000))).await.unwrap_err();
        assert!(error.contains("together"), "{error}");

        ann.end(held[0], "ROLLBACK").await.unwrap();
        let again = bob.link(1, None);
        bob.insert(again, "", &batch(&rows(5, 20_000))).await.unwrap();
        bob.end(of_bob, "COMMIT").await.unwrap();
    });
}
