//! SQL from the host, run as a client of the given context would.

use std::sync::Arc;

use datafusion::common::ScalarValue;
use n6k_fusion_core::context::Context;
use n6k_fusion_core::database::Database;
use n6k_fusion_core::grants::{Governed, GrantSpec};
use n6k_fusion_crossing::served::Served;
use n6k_fusion_host_sql::{Local, Ran};
use n6k_fusion_testing::memory::{self, Memory, Row, row};
use n6k_fusion_testing::{run, serving};
use tokio::runtime::Handle;

fn three() -> Vec<Row> {
    vec![row(1, "a", 1.0, "x"), row(2, "b", 2.0, "y"), row(3, "c", 3.0, "x")]
}

fn local(served: &Arc<Served>) -> Local {
    Local::new(Arc::clone(served), Context::default(), Handle::current())
}

async fn rows(local: &Local, sql: &str) -> Vec<Row> {
    match local.query(sql).await {
        Ok(rows) => memory::rows(&rows.batches),
        Err(e) => panic!("{sql}: {}", e.message),
    }
}

async fn count(local: &Local, sql: &str) -> u64 {
    local.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {}", e.message))
}

fn said(e: &n6k_fusion_crossing::error::LinkError) -> String {
    format!("{}: {}", e.exception_type, e.message)
}

async fn refusal(local: &Local, sql: &str) -> String {
    match local.query(sql).await {
        Err(e) => said(&e),
        Ok(_) => panic!("{sql} ran"),
    }
}

async fn write_refusal(local: &Local, sql: &str) -> String {
    match local.execute(sql).await {
        Err(e) => said(&e),
        Ok(_) => panic!("{sql} ran"),
    }
}

#[test]
fn select_reads_what_is_served() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", memory as _)]);
        let local = local(&served);
        let read = rows(&local, "SELECT * FROM db.main.items WHERE price > 1 ORDER BY id").await;
        assert_eq!(read, three()[1..].to_vec());
        let raised = rows(&local, "SELECT id, name, price + 1, cat FROM db.main.items WHERE id = 1").await;
        assert_eq!(raised, vec![row(1, "a", 2.0, "x")]);
    });
}

#[test]
fn one_database_may_go_unnamed() {
    run(async {
        let served = serving([("db", Arc::new(Memory::new(&three())) as _)]);
        let local = local(&served);
        assert_eq!(rows(&local, "SELECT * FROM main.items WHERE id = 1").await, vec![three()[0].clone()]);
        assert_eq!(rows(&local, "SELECT * FROM items WHERE id = 1").await, vec![three()[0].clone()]);
    });
}

#[test]
fn grants_filter_what_is_read() {
    run(async {
        let grants = vec![GrantSpec::new("main", "items", "select", Some("cat = $cat"))];
        let governed = Governed::new(Arc::new(Memory::new(&three())), grants).unwrap();
        let served = serving([("db", Arc::new(governed) as Arc<dyn Database>)]);
        let context: Context = Arc::new([("cat".to_owned(), ScalarValue::from("x"))].into());
        let local = Local::new(Arc::clone(&served), context, Handle::current());
        let read = rows(&local, "SELECT * FROM db.main.items ORDER BY id").await;
        assert_eq!(read, vec![three()[0].clone(), three()[2].clone()]);
        let hidden = refusal(&local, "SELECT * FROM db.main.hidden").await;
        assert!(hidden.contains("hidden"), "{hidden}");
    });
}

#[test]
fn what_is_not_a_read_is_refused() {
    run(async {
        let served = serving([("db", Arc::new(Memory::new(&three())) as _)]);
        let local = local(&served);
        for sql in ["CREATE TABLE t (a INT)", "EXPLAIN SELECT 1", "SET datafusion.execution.batch_size = 1"] {
            let refused = refusal(&local, sql).await;
            assert!(refused.starts_with("Permission") || refused.starts_with("Not implemented"), "{sql}: {refused}");
        }
    });
}

#[test]
fn insert_update_delete_then_commit() {
    run(async {
        // `Memory` has no transactions: one write in each.
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", Arc::clone(&memory) as _)]);
        let local = local(&served);
        assert_eq!(count(&local, "INSERT INTO db.main.items VALUES (4, 'd', 4.0, 'z')").await, 1);
        local.commit().await.unwrap();
        assert_eq!(count(&local, "INSERT INTO db.main.items (id, name) VALUES (5, 'e')").await, 1);
        local.commit().await.unwrap();
        assert_eq!(count(&local, "UPDATE db.main.items SET price = price + 10 WHERE cat = 'x'").await, 2);
        local.commit().await.unwrap();
        assert_eq!(count(&local, "DELETE FROM db.main.items WHERE id = 2").await, 1);
        local.commit().await.unwrap();
        let held = memory.stored();
        assert_eq!(
            held,
            vec![
                row(1, "a", 11.0, "x"),
                row(3, "c", 13.0, "x"),
                row(4, "d", 4.0, "z"),
                (5, Some("e".to_owned()), None, None),
            ]
        );
    });
}

#[test]
fn insert_from_a_select() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", Arc::clone(&memory) as _)]);
        let local = local(&served);
        let sql = "INSERT INTO db.main.items SELECT id + 10, name, price, cat FROM db.main.items WHERE cat = 'y'";
        assert_eq!(count(&local, sql).await, 1);
        local.commit().await.unwrap();
        assert!(memory.stored().contains(&row(12, "b", 2.0, "y")));
    });
}

#[test]
fn writes_keep_to_grants() {
    run(async {
        let grants = vec![GrantSpec::new("main", "items", "select", None)];
        let governed = Governed::new(Arc::new(Memory::new(&three())), grants).unwrap();
        let served = serving([("db", Arc::new(governed) as Arc<dyn Database>)]);
        let local = local(&served);
        let refused = write_refusal(&local, "DELETE FROM db.main.items WHERE id = 1").await;
        assert!(refused.starts_with("Permission"), "{refused}");
    });
}

#[test]
fn a_write_reads_nothing_it_may_not() {
    run(async {
        let grants = vec![GrantSpec::everything("insert", None), GrantSpec::new("main", "items", "select", None)];
        let governed = Governed::new(Arc::new(Memory::new(&three())), grants).unwrap();
        let served = serving([("db", Arc::new(governed) as Arc<dyn Database>)]);
        let local = local(&served);
        let refused = write_refusal(&local, "INSERT INTO db.main.items SELECT * FROM db.main.hidden").await;
        assert!(refused.contains("hidden"), "{refused}");
    });
}

#[test]
fn query_runs_no_write_and_execute_no_read() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", Arc::clone(&memory) as _)]);
        let local = local(&served);
        let refused = refusal(&local, "DELETE FROM db.main.items").await;
        assert!(refused.contains("execute"), "{refused}");
        let refused = write_refusal(&local, "SELECT * FROM db.main.items").await;
        assert!(refused.contains("query"), "{refused}");
        local.commit().await.unwrap();
        assert_eq!(memory.stored(), three());
    });
}

fn text_of(rows: &n6k_fusion_core::write::Rows) -> Vec<String> {
    let batch = datafusion::arrow::compute::concat_batches(&rows.schema, &rows.batches).unwrap();
    (0..batch.num_rows())
        .map(|i| datafusion::arrow::util::display::array_value_to_string(batch.column(0), i).unwrap())
        .collect()
}

async fn one(local: &Local, sql: &str) -> String {
    let rows = local.query(sql).await.unwrap_or_else(|e| panic!("{sql}: {}", e.message));
    text_of(&rows).join(",")
}

#[test]
fn integers_sum_without_wrapping() {
    run(async {
        let big = i64::MAX - 1;
        let served =
            serving([("db", Arc::new(Memory::new(&[row(big, "a", 1.0, "x"), row(big - 1, "b", 2.0, "y")])) as _)]);
        let local = local(&served);
        assert_eq!(one(&local, "SELECT sum(id) FROM db.main.items").await, "18446744073709551611");
    });
}

#[test]
fn functions_only_datafusion_has_run() {
    run(async {
        let served = serving([("db", Arc::new(Memory::new(&three())) as _)]);
        let local = local(&served);
        assert_eq!(one(&local, "SELECT power(price, 2.0) FROM db.main.items WHERE id = 3").await, "9.0");
        assert_eq!(one(&local, "SELECT iszero(price) FROM db.main.items WHERE id = 1").await, "false");
    });
}

fn shape(ran: &[Ran]) -> Vec<String> {
    ran.iter()
        .map(|ran| match ran {
            Ran::Rows(rows) => format!("rows {}", rows.count()),
            Ran::Written { verb, count } => format!("{verb} {count}"),
            Ran::Began => "begin".to_owned(),
            Ran::Committed => "commit".to_owned(),
            Ran::RolledBack => "rollback".to_owned(),
        })
        .collect()
}

#[test]
fn run_gives_each_statement_its_result() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", Arc::clone(&memory) as _)]);
        let local = local(&served);
        let script = local
            .run("SELECT * FROM db.main.items; INSERT INTO db.main.items VALUES (4, 'd', 4.0, 'z'); COMMIT; SELECT * FROM db.main.items")
            .await;
        assert!(script.error.is_none(), "{}", said(script.error.as_ref().unwrap()));
        assert_eq!(shape(&script.ran), ["rows 3", "insert 1", "commit", "rows 4"]);
    });
}

#[test]
fn run_begin_and_commit() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", Arc::clone(&memory) as _)]);
        let local = local(&served);
        let script = local.run("BEGIN; DELETE FROM db.main.items WHERE id = 2; COMMIT").await;
        assert!(script.error.is_none(), "{}", said(script.error.as_ref().unwrap()));
        assert_eq!(shape(&script.ran), ["begin", "delete 1", "commit"]);
        assert_eq!(memory.stored(), vec![three()[0].clone(), three()[2].clone()]);
    });
}

#[test]
fn run_stops_at_an_error_and_aborts_until_rollback() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", Arc::clone(&memory) as _)]);
        let local = local(&served);
        let script = local
            .run("SELECT 1; SELECT * FROM db.main.nothing; INSERT INTO db.main.items VALUES (4, 'd', 4.0, 'z')")
            .await;
        assert_eq!(shape(&script.ran), ["rows 1"]);
        assert!(script.error.is_some());
        let after = local.run("SELECT 1").await;
        let error = after.error.expect("aborted");
        assert!(error.message.contains("rolled back"), "{}", said(&error));
        let script = local.run("ROLLBACK; SELECT 1").await;
        assert!(script.error.is_none(), "{}", said(script.error.as_ref().unwrap()));
        assert_eq!(shape(&script.ran), ["rollback", "rows 1"]);
        assert_eq!(memory.stored(), three());
    });
}

#[test]
fn run_refuses_savepoints_and_ddl() {
    run(async {
        let served = serving([("db", Arc::new(Memory::new(&three())) as _)]);
        for sql in ["SAVEPOINT a", "ROLLBACK TO a", "CREATE TABLE t (a INT)", "COMMIT AND CHAIN"] {
            let local = local(&served);
            let error = local.run(sql).await.error.unwrap_or_else(|| panic!("{sql} ran"));
            assert!(
                error.exception_type == "Not implemented" || error.exception_type == "Permission",
                "{sql}: {}",
                said(&error)
            );
        }
    });
}

#[test]
fn query_takes_one_statement() {
    run(async {
        let served = serving([("db", Arc::new(Memory::new(&three())) as _)]);
        let local = local(&served);
        refusal(&local, "SELECT 1; SELECT 2").await;
    });
}
