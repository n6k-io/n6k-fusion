//! SQL a client sends, as `QUERY` and `EXEC`.

use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::array::{Array, Int64Array};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::record_batch::RecordBatch;
use n6k_fusion_common::context::Context;
use n6k_fusion_common::memory::ServerMemory;
use n6k_fusion_crossing::event::{Events, Kind, Outcome};
use n6k_fusion_crossing::frame::*;
use n6k_fusion_crossing::served::Served;
use n6k_fusion_host_sql::Planner;
use n6k_fusion_protocol::provider::{GrantSpec, Provider};
use n6k_fusion_scan::Scanned;
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{Memory, Row, everything, holding, row};
use n6k_fusion_testing::{assert_memory_released, run, serving, serving_by, serving_within};
use rmpv::Value;
use tokio::time::timeout;

fn three() -> Vec<Row> {
    vec![row(1, "a", 1.0, "x"), row(2, "b", 2.0, "y"), row(3, "c", 3.0, "x")]
}

async fn granted(memory: &Arc<Memory>, grants: Vec<GrantSpec>) -> Arc<dyn Provider> {
    let provider = Scanned::new(Arc::clone(memory) as _);
    assert_eq!(provider.set_grants(grants).await.unwrap(), []);
    Arc::new(provider)
}

async fn joined(served: &Arc<Served>, catalogs: &[&str]) -> Client {
    Client::with_sql(served, Context::default(), catalogs, Arc::new(Planner)).await
}

fn ask(client: &mut Client, (ns, id): (i64, i64), op: i64, sql: &str) {
    let request = [("t", FT_REQ), ("id", id), ("ns", ns), ("op", op)].map(|(key, value)| (key, Value::from(value)));
    client.send([request.to_vec(), vec![("sql", sql.into())]].concat(), &[]);
}

fn control(client: &mut Client, id: i64, frame_type: i64, rest: Vec<(&str, Value)>) {
    client.send([vec![("t", frame_type.into()), ("id", id.into()), ("ns", 1.into())], rest].concat(), &[]);
}

type Answer = Result<(Vec<RecordBatch>, Header), (String, String)>;

/// Takes every chunk of the one request that is running.
async fn answer(client: &mut Client, (ns, id): (i64, i64)) -> Answer {
    let mut arrow = Vec::new();
    loop {
        let (header, body) = client.recv().await;
        assert_eq!((header.int("ns"), header.int("id")), (Some(ns), Some(id)));
        match header.frame_type() {
            FT_RESP_SCHEMA => arrow.extend(body),
            FT_RESP_CHUNK => {
                arrow.extend(body);
                client.send(vec![("t", FT_CREDIT.into()), ("id", id.into()), ("ns", ns.into()), ("n", 1.into())], &[]);
            }
            FT_RESP_END => {
                let batches = match arrow.is_empty() {
                    true => Vec::new(),
                    false => StreamReader::try_new(&arrow[..], None).unwrap().collect::<Result<_, _>>().unwrap(),
                };
                return Ok((batches, header));
            }
            FT_ERR => {
                let said = |key| header.str(key).unwrap().to_owned();
                return Err((said("exception_type"), said("exception_message")));
            }
            other => panic!("frame type {other}"),
        }
    }
}

async fn query(client: &mut Client, sql: &str) -> Vec<RecordBatch> {
    ask(client, (1, 1), OP_QUERY, sql);
    answer(client, (1, 1)).await.unwrap_or_else(|e| panic!("{sql}: {e:?}")).0
}

async fn refused(client: &mut Client, op: i64, sql: &str) -> (String, String) {
    ask(client, (1, 1), op, sql);
    answer(client, (1, 1)).await.map(|_| ()).expect_err(sql)
}

fn numbers(batches: &[RecordBatch]) -> Vec<i64> {
    let column = |batch: &RecordBatch| batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec();
    batches.iter().flat_map(column).collect()
}

#[test]
fn query_gives_named_columns_of_the_catalog_it_is_asked_of() {
    run(async {
        let served = serving([("a", holding(&three())), ("b", holding(&[row(9, "z", 1.0, "x")]))]);
        let mut client = joined(&served, &["a", "b"]).await;
        let rows = query(&mut client, "SELECT id AS n, name FROM items ORDER BY id").await;
        assert_eq!(numbers(&rows), [1, 2, 3]);
        let schema = rows[0].schema();
        assert_eq!(schema.fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(), ["n", "name"]);

        ask(&mut client, (2, 1), OP_QUERY, "SELECT id FROM items");
        assert_eq!(numbers(&answer(&mut client, (2, 1)).await.unwrap().0), [9]);
        assert_eq!(numbers(&query(&mut client, "SELECT id FROM b.main.items").await), [9]);
        assert_eq!(numbers(&query(&mut client, "SELECT id FROM items WHERE false").await), [0; 0]);
    });
}

/// More rows than a client has credit for.
fn many() -> Vec<Row> {
    (0..40_000).map(|id| row(id, "n", 1.0, "x")).collect()
}

/// Takes what comes until nothing does.
async fn chunks(client: &mut Client) -> usize {
    let mut chunks = 0;
    while let Ok((header, _)) = timeout(Duration::from_millis(300), client.recv()).await {
        chunks += usize::from(header.frame_type() == FT_RESP_CHUNK);
    }
    chunks
}

#[test]
fn query_waits_for_credit_while_others_run() {
    run(async {
        let served = serving([("db", holding(&many()))]);
        let mut client = joined(&served, &["db"]).await;
        ask(&mut client, (1, 1), OP_QUERY, "SELECT id FROM items");
        assert_eq!(chunks(&mut client).await, DEFAULT_BATCH_CREDITS as usize);

        ask(&mut client, (1, 2), OP_QUERY, "SELECT count(*) FROM items");
        assert_eq!(numbers(&answer(&mut client, (1, 2)).await.unwrap().0), [40_000]);

        control(&mut client, 1, FT_CREDIT, vec![("n", 2.into())]);
        assert_eq!(chunks(&mut client).await, 2);

        control(&mut client, 1, FT_CANCEL, Vec::new());
        let (end, _) = client.recv().await;
        assert_eq!((end.frame_type(), end.int("id"), end.bool("cancelled")), (FT_RESP_END, Some(1), Some(true)));
        assert_eq!(
            query(&mut client, "SELECT id FROM items").await.iter().map(|b| b.num_rows()).sum::<usize>(),
            40_000
        );
    });
}

#[test]
fn an_id_may_be_used_again_once_it_is_answered() {
    run(async {
        let served = serving([("db", holding(&three()))]);
        let mut client = joined(&served, &["db"]).await;
        for _ in 0..500 {
            assert_eq!(numbers(&query(&mut client, "SELECT id FROM items WHERE id = 1").await), [1]);
            refused(&mut client, OP_QUERY, "SELECT * FROM nope").await;
        }
    });
}

#[test]
fn writes_are_saved_before_they_are_answered() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", granted(&memory, everything()).await)]);
        let mut client = joined(&served, &["db"]).await;
        ask(&mut client, (1, 1), OP_EXEC, "DELETE FROM items WHERE cat = 'x'");
        let (rows, end) = answer(&mut client, (1, 1)).await.unwrap();
        assert_eq!((rows.len(), end.int("rowcount")), (0, Some(2)));
        assert_eq!(memory.stored(), [three()[1].clone()]);

        let count = query(&mut client, "INSERT INTO items VALUES (7, 'g', 7.0, 'z')").await;
        assert_eq!((numbers(&count), count[0].schema().field(0).name().as_str()), (vec![1], "Count"));
        assert_eq!(memory.stored().len(), 2);
    });
}

#[test]
fn grants_hold() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let grants = vec![GrantSpec::new("main", "items", "select", Some("cat = $cat"))];
        let served = serving([("db", granted(&memory, grants).await)]);
        let context: Context = Arc::new([("cat".to_owned(), "y".into())].into());
        let mut client = Client::with_sql(&served, context, &["db"], Arc::new(Planner)).await;
        assert_eq!(numbers(&query(&mut client, "SELECT id FROM items").await), [2]);
        for op in [OP_QUERY, OP_EXEC] {
            let (kind, _) = refused(&mut client, op, "DELETE FROM items").await;
            assert_eq!(kind, "PermissionException");
        }
        let (kind, _) = refused(&mut client, OP_QUERY, "SELECT * FROM hidden").await;
        assert_eq!(kind, "PermissionException");
        assert_eq!(memory.stored(), three());
    });
}

#[test]
fn what_is_not_served_is_refused() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", granted(&memory, everything()).await)]);
        let mut client = joined(&served, &["db"]).await;
        for (sql, says) in [
            ("SELECT * FROM (SELECT id FROM items) POSITIONAL JOIN (SELECT id FROM items)", "POSITIONAL JOIN"),
            ("SELECT * FROM items positional /* a */ join items b", "POSITIONAL JOIN"),
            ("ATTACH 'n6k://elsewhere' AS up (TYPE n6k)", "ATTACH"),
            ("ATTACH IF NOT EXISTS 'n6k://elsewhere' AS up (TYPE n6k)", "ATTACH"),
            ("DETACH up", "DETACH"),
            ("CREATE OR REPLACE SECRET s (TYPE n6k, TOKEN 'sesame', SCOPE 'x')", "CREATE SECRET"),
            ("CREATE SECRET (TYPE n6k, TOKEN 'sesame')", "CREATE SECRET"),
            ("CREATE TABLE t (a INT)", ""),
            ("DROP TABLE items", ""),
            ("COPY items TO '/tmp/x.csv'", ""),
            ("DELETE FROM items; DELETE FROM items", "one statement"),
            ("BEGIN", ""),
            ("", "no statement"),
        ] {
            for op in [OP_QUERY, OP_EXEC] {
                let (_, message) = refused(&mut client, op, sql).await;
                assert!(message.contains(says) && !message.contains("sesame"), "{sql}: {message}");
            }
        }
        let (_, message) = refused(&mut client, OP_EXEC, "SELECT 1").await;
        assert!(message.contains("QUERY"), "{message}");
        control(&mut client, 1, FT_REQ, vec![("op", OP_QUERY.into())]);
        assert!(answer(&mut client, (1, 1)).await.map(|_| ()).unwrap_err().1.contains("needs sql"));
        assert_eq!(memory.stored(), three());

        // It is an alias if it is said to be one.
        let named = "SELECT positional.id FROM items AS positional JOIN items b ON positional.id = b.id";
        assert_eq!(query(&mut client, named).await.iter().map(|rows| rows.num_rows()).sum::<usize>(), 3);
    });
}

async fn survives(sql: &str) {
    let served = serving([("db", holding(&three()))]);
    let mut client = joined(&served, &["db"]).await;
    client.with_patience(60);
    ask(&mut client, (1, 1), OP_QUERY, sql);
    let answered = answer(&mut client, (1, 1)).await;
    if let Err((_, message)) = answered {
        assert!(!message.contains("failed on this statement"), "{message}");
    }
    client.still_answers().await;
}

#[test]
fn survives_nested_parentheses() {
    run(survives(&format!("SELECT {}1{}", "(".repeat(20_000), ")".repeat(20_000))));
}

#[test]
fn survives_a_long_sum() {
    run(survives(&format!("SELECT 1{}", " + 1".repeat(20_000))));
}

#[test]
fn survives_a_long_condition() {
    run(survives(&format!("SELECT id FROM items WHERE id = 1{}", " OR id = 2".repeat(20_000))));
}

#[test]
fn survives_nested_not() {
    run(survives(&format!("SELECT {} true", "NOT ".repeat(20_000))));
}

#[test]
fn survives_a_long_union() {
    run(survives(&format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(5_000))));
}

#[test]
fn survives_a_long_chain_of_casts() {
    run(survives(&format!("SELECT 1{}", "::BIGINT".repeat(20_000))));
}

#[test]
fn survives_a_long_join() {
    run(survives(&format!("SELECT 1 FROM items{}", " CROSS JOIN items".repeat(2_000))));
}

#[test]
fn survives_a_long_union_with_commas() {
    run(survives(&format!("SELECT 1, 2{}", " UNION ALL SELECT 1, 2".repeat(5_000))));
}

#[test]
fn long_sql_runs() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", granted(&memory, everything()).await)]);
        let mut client = joined(&served, &["db"]).await;
        client.with_patience(60);
        for sql in [
            format!("SELECT 1{}", " + 1".repeat(100)),
            format!("SELECT id FROM items WHERE id = 1{}", " OR id = 2".repeat(100)),
            format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(100)),
            format!("SELECT 1{}", "::BIGINT".repeat(100)),
        ] {
            query(&mut client, &sql).await;
        }
        let rows: Vec<String> = (10..3_010).map(|id| format!("({id}, 'n', -1.0, 'x')")).collect();
        query(&mut client, &format!("INSERT INTO items VALUES {}", rows.join(", "))).await;
        assert_eq!(memory.stored().len(), 3_003);
    });
}

#[test]
fn survives_an_open_string() {
    run(survives("SELECT '"));
}

#[test]
fn memory_is_the_connections() {
    run(async {
        let served = serving_within(ServerMemory::new(8 << 20, 1 << 20), [("db", holding(&three()))]);
        let mut client = joined(&served, &["db"]).await;
        let (kind, message) = refused(&mut client, OP_QUERY, &format!("SELECT '{}'", "a".repeat(600_000))).await;
        assert_eq!(kind, "OutOfMemoryException", "{message}");
        query(&mut client, "SELECT * FROM items").await;
        assert_memory_released(&served).await;
    });
}

#[test]
fn the_host_is_told() {
    run(async {
        let (events, mut told) = Events::new();
        let served = serving_by(Served::within(ServerMemory::default(), None, events), [("db", holding(&three()))]);
        let mut client = joined(&served, &["db"]).await;
        query(&mut client, "SELECT * FROM items").await;
        refused(&mut client, OP_QUERY, "SELECT * FROM nope").await;
        let mut said = Vec::new();
        for _ in 0..4 {
            let event = told.recv().await.unwrap();
            said.push((event.kind, event.verb, event.tables.len(), event.rows, event.outcome));
        }
        let statement = |verb, tables, rows, outcome| (Kind::Statement, verb, tables, rows, outcome);
        assert!(said.contains(&statement(Some("select"), 1, Some(3), Outcome::Ok)), "{said:?}");
        assert!(said.contains(&statement(None, 0, None, Outcome::Error)), "{said:?}");
        assert!(said.contains(&(Kind::Transaction, Some("commit"), 0, None, Outcome::Ok)), "{said:?}");
        assert!(said.contains(&(Kind::Transaction, Some("rollback"), 0, None, Outcome::Error)), "{said:?}");
    });
}

#[test]
fn without_a_planner_neither_is_served() {
    run(async {
        let mut client = Client::new(&serving([("db", holding(&three()))]), &["db"]).await;
        for op in [OP_QUERY, OP_EXEC] {
            assert_eq!(refused(&mut client, op, "SELECT 1").await.0, "NotImplementedException");
        }
    });
}
