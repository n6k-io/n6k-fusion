//! SQL from the host, run as a client of the given context would.

use std::sync::Arc;

use datafusion::arrow::record_batch::RecordBatch;
use futures::FutureExt;
use n6k_fusion_common::context::Context;
use n6k_fusion_host_sql::{Local, Ran, Rows};
use n6k_fusion_protocol::provider::{GrantSpec, Provider};
use n6k_fusion_scan::Scanned;
use n6k_fusion_serving::served::Served;
use n6k_fusion_serving::sql::SqlDialect;
use n6k_fusion_testing::memory::{self, Memory, Row, everything, row};
use n6k_fusion_testing::plans::{all_of, captured, fixture, nullable_type};
use n6k_fusion_testing::{run, serving};
use serde_json::{Value as Json, json};
use tokio::runtime::Handle;

/// `memory`, under `grants`.
fn granted(memory: &Arc<Memory>, grants: Vec<GrantSpec>) -> Arc<dyn Provider> {
    let provider = Scanned::new(Arc::clone(memory) as _);
    assert_eq!(provider.set_grants(grants).now_or_never().unwrap().unwrap(), []);
    Arc::new(provider)
}

fn open(memory: &Arc<Memory>) -> Arc<dyn Provider> {
    granted(memory, everything())
}

fn three() -> Vec<Row> {
    vec![row(1, "a", 1.0, "x"), row(2, "b", 2.0, "y"), row(3, "c", 3.0, "x")]
}

fn local(served: &Arc<Served>) -> Local {
    Local::new(Arc::clone(served), Context::default(), Handle::current())
}

async fn rows(local: &Local, sql: &str) -> Vec<Row> {
    match local.query(sql, SqlDialect::DuckDb).await {
        Ok(rows) => memory::rows(&rows.batches),
        Err(e) => panic!("{sql}: {}", e.message),
    }
}

async fn count(local: &Local, sql: &str) -> u64 {
    local.execute(sql, SqlDialect::DuckDb).await.unwrap_or_else(|e| panic!("{sql}: {}", e.message))
}

fn said(e: &n6k_fusion_serving::error::LinkError) -> String {
    format!("{}: {}", e.exception_type, e.message)
}

async fn refusal(local: &Local, sql: &str) -> String {
    match local.query(sql, SqlDialect::DuckDb).await {
        Err(e) => said(&e),
        Ok(_) => panic!("{sql} ran"),
    }
}

async fn write_refusal(local: &Local, sql: &str) -> String {
    match local.execute(sql, SqlDialect::DuckDb).await {
        Err(e) => said(&e),
        Ok(_) => panic!("{sql} ran"),
    }
}

#[test]
fn select_reads_what_is_served() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", open(&memory))]);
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
        let served = serving([("db", open(&Arc::new(Memory::new(&three()))))]);
        let local = local(&served);
        assert_eq!(rows(&local, "SELECT * FROM main.items WHERE id = 1").await, vec![three()[0].clone()]);
        assert_eq!(rows(&local, "SELECT * FROM items WHERE id = 1").await, vec![three()[0].clone()]);
    });
}

#[test]
fn grants_filter_what_is_read() {
    run(async {
        let grants = vec![GrantSpec::new("main", "items", "select", Some("cat = $cat"))];
        let served = serving([("db", granted(&Arc::new(Memory::new(&three())), grants))]);
        let context: Context = Arc::new([("cat".to_owned(), "x".into())].into());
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
        let served = serving([("db", open(&Arc::new(Memory::new(&three()))))]);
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
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", open(&memory))]);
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
        let served = serving([("db", open(&memory))]);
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
        let served = serving([("db", granted(&Arc::new(Memory::new(&three())), grants))]);
        let local = local(&served);
        let refused = write_refusal(&local, "DELETE FROM db.main.items WHERE id = 1").await;
        assert!(refused.starts_with("Permission"), "{refused}");
    });
}

#[test]
fn a_write_reads_nothing_it_may_not() {
    run(async {
        let grants = ["select", "insert"].map(|verb| GrantSpec::new("main", "items", verb, None)).to_vec();
        let served = serving([("db", granted(&Arc::new(Memory::new(&three())), grants))]);
        let local = local(&served);
        let refused = write_refusal(&local, "INSERT INTO db.main.items SELECT * FROM db.main.hidden").await;
        assert!(refused.contains("hidden"), "{refused}");
    });
}

#[test]
fn query_runs_no_write_and_execute_no_read() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", open(&memory))]);
        let local = local(&served);
        let refused = refusal(&local, "DELETE FROM db.main.items").await;
        assert!(refused.contains("execute"), "{refused}");
        let refused = write_refusal(&local, "SELECT * FROM db.main.items").await;
        assert!(refused.contains("query"), "{refused}");
        local.commit().await.unwrap();
        assert_eq!(memory.stored(), three());
    });
}

fn text_of(rows: &Rows) -> Vec<String> {
    let batch = datafusion::arrow::compute::concat_batches(&rows.schema, &rows.batches).unwrap();
    (0..batch.num_rows())
        .map(|i| datafusion::arrow::util::display::array_value_to_string(batch.column(0), i).unwrap())
        .collect()
}

async fn one(local: &Local, sql: &str) -> String {
    let rows = local.query(sql, SqlDialect::DuckDb).await.unwrap_or_else(|e| panic!("{sql}: {}", e.message));
    text_of(&rows).join(",")
}

#[test]
fn integers_sum_without_wrapping() {
    run(async {
        let big = i64::MAX - 1;
        let served =
            serving([("db", open(&Arc::new(Memory::new(&[row(big, "a", 1.0, "x"), row(big - 1, "b", 2.0, "y")]))))]);
        let local = local(&served);
        assert_eq!(one(&local, "SELECT sum(id) FROM db.main.items").await, "18446744073709551611");
    });
}

#[test]
fn functions_only_datafusion_has_run() {
    run(async {
        let served = serving([("db", open(&Arc::new(Memory::new(&three()))))]);
        let local = local(&served);
        assert_eq!(one(&local, "SELECT power(price, 2.0) FROM db.main.items WHERE id = 3").await, "9.0");
        let iszero = "SELECT iszero(price) FROM db.main.items WHERE id = 1";
        let rows = local.query(iszero, SqlDialect::DataFusion).await.map_err(|e| e.message).unwrap();
        assert_eq!(text_of(&rows), ["false"]);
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
        let served = serving([("db", open(&memory))]);
        let local = local(&served);
        let script = local
            .run("SELECT * FROM db.main.items; INSERT INTO db.main.items VALUES (4, 'd', 4.0, 'z'); COMMIT; SELECT * FROM db.main.items", SqlDialect::DuckDb)
            .await;
        assert!(script.error.is_none(), "{}", said(script.error.as_ref().unwrap()));
        assert_eq!(shape(&script.ran), ["rows 3", "insert 1", "commit", "rows 4"]);
    });
}

#[test]
fn run_begin_and_commit() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", open(&memory))]);
        let local = local(&served);
        let script = local.run("BEGIN; DELETE FROM db.main.items WHERE id = 2; COMMIT", SqlDialect::DuckDb).await;
        assert!(script.error.is_none(), "{}", said(script.error.as_ref().unwrap()));
        assert_eq!(shape(&script.ran), ["begin", "delete 1", "commit"]);
        assert_eq!(memory.stored(), vec![three()[0].clone(), three()[2].clone()]);
    });
}

#[test]
fn run_stops_at_an_error_and_aborts_until_rollback() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", open(&memory))]);
        let local = local(&served);
        let script = local
            .run(
                "SELECT 1; SELECT * FROM db.main.nothing; INSERT INTO db.main.items VALUES (4, 'd', 4.0, 'z')",
                SqlDialect::DuckDb,
            )
            .await;
        assert_eq!(shape(&script.ran), ["rows 1"]);
        assert!(script.error.is_some());
        let after = local.run("SELECT 1", SqlDialect::DuckDb).await;
        let error = after.error.expect("aborted");
        assert!(error.message.contains("rolled back"), "{}", said(&error));
        let script = local.run("ROLLBACK; SELECT 1", SqlDialect::DuckDb).await;
        assert!(script.error.is_none(), "{}", said(script.error.as_ref().unwrap()));
        assert_eq!(shape(&script.ran), ["rollback", "rows 1"]);
        assert_eq!(memory.stored(), three());
    });
}

#[test]
fn run_refuses_savepoints_and_ddl() {
    run(async {
        let served = serving([("db", open(&Arc::new(Memory::new(&three()))))]);
        for sql in ["SAVEPOINT a", "ROLLBACK TO a", "CREATE TABLE t (a INT)", "COMMIT AND CHAIN"] {
            let local = local(&served);
            let error = local.run(sql, SqlDialect::DuckDb).await.error.unwrap_or_else(|| panic!("{sql} ran"));
            assert!(
                error.exception_type == "Not implemented" || error.exception_type == "Permission",
                "{sql}: {}",
                said(&error)
            );
        }
    });
}

#[test]
fn a_write_takes_the_only_database_there_is() {
    run(async {
        let served = serving([("db", open(&Arc::new(Memory::new(&three()))))]);
        for sql in ["DELETE FROM items WHERE id = 1", "UPDATE main.items SET name = 'q' WHERE id = 1"] {
            assert_eq!(count(&local(&served), sql).await, 1, "{sql}");
        }
    });
}

#[test]
fn casts_are_named_apart_only_where_they_clash() {
    run(async {
        let served = serving([("db", open(&Arc::new(Memory::new(&three()))))]);
        let local = local(&served);
        for (sql, expected) in [
            (
                "SELECT CAST(id AS DOUBLE), sum(price::BIGINT) + 1 FROM items i GROUP BY 1",
                vec!["i.id", "sum(i.price) + Int64(1)"],
            ),
            ("SELECT id, id::DOUBLE FROM items i", vec!["id", "i.id"]),
            ("SELECT id::DOUBLE, id::VARCHAR FROM items i", vec!["CAST(i.id AS DOUBLE)", "CAST(i.id AS VARCHAR)"]),
            ("SELECT id::DOUBLE::VARCHAR FROM items i", vec!["i.id"]),
        ] {
            let schema = local.query(sql, SqlDialect::DuckDb).await.map_err(|e| e.message).unwrap().schema;
            let names: Vec<&str> = schema.fields().iter().map(|field| field.name().as_str()).collect();
            assert_eq!(names, expected, "{sql}");
        }
    });
}

#[test]
fn arithmetic_is_as_on_the_wire() {
    run(async {
        let served = serving([("db", open(&Arc::new(Memory::new(&three()))))]);
        let local = local(&served);
        for (sql, expected) in [
            ("SELECT 7 / 2", "3.5"),
            ("SELECT id / 2 FROM items WHERE id = 3", "1.5"),
            ("SELECT 7 // 2", "3"),
            ("SELECT 2 ^ 3", "8.0"),
            ("SELECT 2 * 3 ^ 2", "18.0"),
        ] {
            assert_eq!(one(&local, sql).await, expected, "{sql}");
        }
        for sql in ["UPDATE items SET price = id // 2 WHERE id ^ 2 = 9", "DELETE FROM items WHERE id / 2 = 1"] {
            assert_eq!(count(&local, sql).await, 1, "{sql}");
            local.commit().await.unwrap();
        }
    });
}

#[test]
fn joins_and_samples_are_as_on_the_wire() {
    run(async {
        let served = serving([("db", open(&Arc::new(Memory::new(&three()))))]);
        let local = local(&served);
        for (sql, expected) in [
            ("SELECT count(b.id) FROM items a POSITIONAL JOIN items b", "3"),
            ("SELECT count(*) FROM items TABLESAMPLE 0 PERCENT", "0"),
            ("SELECT count(*) FROM items USING SAMPLE 2 ROWS", "2"),
            ("SELECT sum(b.id) FROM items a ASOF JOIN items b ON a.id > b.id", "3"),
            ("SELECT count(*) FROM (SELECT DISTINCT ON (cat) * FROM items) s", "2"),
            ("WITH m AS MATERIALIZED (SELECT id FROM items) SELECT count(*) FROM m a, m b", "9"),
        ] {
            assert_eq!(one(&local, sql).await, expected, "{sql}");
        }
    });
}

#[test]
fn a_dialect_says_how_sql_is_read() {
    const LAST: &str =
        "SELECT coalesce(x, 0) FROM (SELECT x FROM (VALUES (1), (NULL), (2)) t(x) ORDER BY x DESC LIMIT 1) s";
    run(async {
        let served = serving([("db", open(&Arc::new(Memory::new(&three()))))]);
        let local = local(&served);
        for (dialect, expected) in [(SqlDialect::DuckDb, "2"), (SqlDialect::DataFusion, "0")] {
            assert_eq!(text_of(&local.query(LAST, dialect).await.map_err(|e| e.message).unwrap()), [expected]);
            let script = local.run(&format!("SELECT 1; {LAST}"), dialect).await;
            let [_, Ran::Rows(rows)] = &script.ran[..] else { panic!("{dialect:?}") };
            assert_eq!(text_of(rows), [expected]);
        }
    });
}

#[test]
fn a_dialect_says_which_functions_there_are() {
    run(async {
        let served = serving([("db", open(&Arc::new(Memory::new(&three()))))]);
        let local = local(&served);
        for (sql, name) in [
            ("SELECT to_char(DATE '2024-02-29', '%Y-%m')", "to_char"),
            ("SELECT TO_CHAR(DATE '2024-02-29', '%Y-%m')", "to_char"),
            ("SELECT arrow_cast(id, 'Utf8') FROM items", "arrow_cast"),
            ("SELECT btrim(name) FROM items", "btrim"),
            ("SELECT make_array(1, 2)", "make_array"),
            ("SELECT id FROM items WHERE id IN (SELECT id FROM items ORDER BY iszero(price))", "iszero"),
        ] {
            let error = local.query(sql, SqlDialect::DuckDb).await.map(|_| ()).unwrap_err();
            assert_eq!(error.message, format!("Function with name {name} does not exist!"), "{sql}");
            local.query(sql, SqlDialect::DataFusion).await.unwrap_or_else(|e| panic!("{sql}: {}", e.message));
        }
        let write = "UPDATE items SET name = btrim(name)";
        let error = local.execute(write, SqlDialect::DuckDb).await.unwrap_err();
        assert_eq!(error.message, "Function with name btrim does not exist!");
        for (sql, expected) in [
            ("SELECT array_length([1, 2])", "2"),
            ("SELECT 2 ^ 3", "8.0"),
            ("SELECT 7 // 2", "3"),
            ("SELECT coalesce(NULL, ifnull(NULL, 3))", "3"),
            ("SELECT trim(' a ') || upper(substring('bcd', 1, 1))", "aB"),
            ("SELECT extract(year FROM DATE '2024-02-29')", "2024"),
        ] {
            assert_eq!(one(&local, sql).await, expected, "{sql}");
        }
    });
}

/// What is refused goes by the operators once `^` is bound: a check of its own, before or after, would refuse others.
#[test]
fn powers_beside_bitwise_operators() {
    run(async {
        let served = serving([("db", open(&Arc::new(Memory::new(&three()))))]);
        let local = local(&served);
        for (sql, duckdb, datafusion) in [
            ("1 << 2 ^ 3 & 4", None, "1"),
            ("1 << 2 & 3", None, "4"),
            ("1 | 2 & 3", None, "3"),
            ("1 | 2 << 3 ^ 4", Some("262145"), "262145"),
            ("1 | 2 ^ 2 | 4", Some("5"), "5"),
            ("1 & 2 | 3", Some("3"), "3"),
            ("1 | (2 & 3)", Some("3"), "3"),
            ("2 * 3 ^ 2 | 1", Some("19"), "19"),
            ("1 + 2 << 1", Some("6"), "6"),
        ] {
            let sql = format!("SELECT {sql}");
            let given = local.query(&sql, SqlDialect::DataFusion).await.map_err(|e| e.message).unwrap();
            assert_eq!(text_of(&given), [datafusion], "{sql}");
            match (local.query(&sql, SqlDialect::DuckDb).await, duckdb) {
                (Ok(given), Some(duckdb)) => assert_eq!(text_of(&given), [duckdb], "{sql}"),
                (Err(error), None) => {
                    assert!(error.message.contains("without parentheses"), "{sql}: {}", error.message)
                }
                (given, _) => panic!("{sql}: {:?}", given.map(|rows| text_of(&rows)).map_err(|e| e.message)),
            }
        }
    });
}

#[test]
fn a_filter_needs_no_where() {
    run(async {
        let served = serving([("db", open(&Arc::new(Memory::new(&three()))))]);
        let local = local(&served);
        for (sql, expected) in [
            ("SELECT count(*) FILTER (id > 1) FROM items", "2"),
            ("SELECT count(*) FILTER (WHERE id > 1) FROM items", "2"),
            ("SELECT count(*) FILTER ((id > 1)) FROM items", "2"),
            ("SELECT sum(id) FILTER (id > 1) - count(*) filter (id = 1) FROM items", "4"),
            ("SELECT filter.a FROM (SELECT 1) filter (a)", "1"),
        ] {
            assert_eq!(one(&local, sql).await, expected, "{sql}");
        }
    });
}

#[test]
fn query_takes_one_statement() {
    run(async {
        let served = serving([("db", open(&Arc::new(Memory::new(&three()))))]);
        let local = local(&served);
        refusal(&local, "SELECT 1; SELECT 2").await;
    });
}

/// As DataFusion runs `sql` over the same rows, planned directly.
async fn directly(sql: &str, held: &[Row]) -> Vec<String> {
    use datafusion::catalog::{CatalogProvider, MemTable, MemoryCatalogProvider, MemorySchemaProvider, SchemaProvider};
    let context = datafusion::prelude::SessionContext::new();
    let schema = Arc::new(MemorySchemaProvider::new());
    for (name, rows) in [("items", held.to_vec()), ("hidden", vec![row(1, memory::SECRET, 1.0, "x")])] {
        let rows = memory::batch(&rows);
        let table = MemTable::try_new(rows.schema(), vec![vec![rows]]).unwrap();
        schema.register_table(name.to_owned(), Arc::new(table)).unwrap();
    }
    let catalog = Arc::new(MemoryCatalogProvider::new());
    catalog.register_schema("main", schema).unwrap();
    context.register_catalog("db", catalog);
    let batches = context.sql(sql).await.unwrap().collect().await.unwrap();
    lines(&batches)
}

fn lines(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> Vec<String> {
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(batches).unwrap().to_string();
    let mut lines: Vec<String> =
        shown.lines().skip(3).filter(|line| !line.starts_with('+')).map(str::to_owned).collect();
    lines.sort();
    lines
}

#[test]
fn reads_give_what_datafusion_gives_planned_directly() {
    run(async {
        let held = [three(), vec![row(4, "d", 4.0, "z"), (5, Some("e".to_owned()), None, None)]].concat();
        let served = serving([("db", open(&Arc::new(Memory::new(&held))))]);
        let local = local(&served);
        for sql in [
            "SELECT * FROM db.main.items",
            "SELECT id, price * 2 AS twice, upper(name) FROM db.main.items WHERE price >= 2 OR price IS NULL",
            "SELECT cat, count(*), sum(price), avg(price), min(name), max(id) FROM db.main.items GROUP BY cat",
            "SELECT cat, count(DISTINCT name) FROM db.main.items GROUP BY cat HAVING count(*) > 1",
            "SELECT a.id, b.id FROM db.main.items a JOIN db.main.items b ON a.cat = b.cat AND a.id < b.id",
            "SELECT a.id, b.name FROM db.main.items a LEFT JOIN db.main.items b ON a.id = b.id + 1",
            "SELECT id FROM db.main.items WHERE id IN (SELECT id FROM db.main.items WHERE cat = 'x')",
            "SELECT id FROM db.main.items i WHERE EXISTS (SELECT 1 FROM db.main.items j WHERE j.id = i.id + 1)",
            "SELECT id, (SELECT max(price) FROM db.main.items) FROM db.main.items",
            "SELECT id, row_number() OVER (PARTITION BY cat ORDER BY id) FROM db.main.items",
            "SELECT id, sum(price) OVER (ORDER BY id) FROM db.main.items",
            "SELECT id FROM db.main.items UNION SELECT id + 10 FROM db.main.items",
            "SELECT id FROM db.main.items UNION ALL SELECT id FROM db.main.items",
            "SELECT id FROM db.main.items ORDER BY price DESC NULLS LAST LIMIT 2 OFFSET 1",
            "SELECT CASE WHEN price > 2 THEN 'big' WHEN price IS NULL THEN 'none' ELSE 'small' END FROM db.main.items",
            "SELECT DISTINCT cat FROM db.main.items",
            "SELECT id FROM db.main.items WHERE name LIKE '%a%' OR name IN ('d', 'e')",
            "SELECT CAST(id AS DOUBLE) / 2, CAST(price AS BIGINT) FROM db.main.items",
            "SELECT coalesce(cat, 'none'), price IS NOT NULL FROM db.main.items",
            "WITH t AS (SELECT cat, sum(price) AS total FROM db.main.items GROUP BY cat) SELECT * FROM t WHERE total > 1",
            "SELECT 1, 'a', 2.5",
        ] {
            let through = match local.query(sql, SqlDialect::DataFusion).await {
                Ok(rows) => lines(&rows.batches),
                Err(e) => panic!("{sql}: {}", said(&e)),
            };
            assert!(!through.is_empty(), "{sql}");
            assert_eq!(through, directly(sql, &held).await, "{sql}");
        }
    });
}

/// `main.typed`: `id`, `j` JSON and `u` UUID.
struct Typed(RecordBatch);

#[async_trait::async_trait]
impl n6k_fusion_scan::Source for Typed {
    fn tables(&self) -> Vec<n6k_fusion_scan::SourceTable> {
        vec![memory::info("typed", &self.0.schema(), &["select"])]
    }

    async fn scan(
        &self,
        _: &str,
        _: &str,
        columns: &[String],
        _: &[n6k_fusion_scan::Expr],
        _: Option<&n6k_fusion_scan::Expr>,
    ) -> Result<n6k_fusion_scan::ScannedRows, n6k_fusion_protocol::provider::Error> {
        let wanted: Vec<usize> = columns.iter().map(|c| self.0.schema().index_of(c).unwrap()).collect();
        Ok(vec![self.0.project(&wanted).unwrap()].into())
    }
}

#[test]
fn columns_are_read_as_the_types_they_are_served_as() {
    use datafusion::arrow::array::{FixedSizeBinaryArray, Int64Array, StringArray};
    use n6k_fusion_common::types::{Column, Columns, Type};
    run(async {
        let columns = Columns::new(vec![
            Column::new("id", Type::Int(n6k_fusion_common::types::Int::I64), true),
            Column::new("j", Type::Json, true),
            Column::new("u", Type::Uuid, true),
        ]);
        let held = RecordBatch::try_new(
            Arc::clone(columns.arrow()),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![r#"{"a":1}"#, "[]"])),
                Arc::new(FixedSizeBinaryArray::try_from_iter([[1u8; 16], [2u8; 16]].into_iter()).unwrap()),
            ],
        )
        .unwrap();
        let other = open(&Arc::new(Memory::new(&three())));
        let served = serving([("db", n6k_fusion_testing::memory::open_to_all(Typed(held))), ("other", other)]);
        let local = local(&served);
        // Split, and each part typed as the client's are.
        let sql = "SELECT t.j, t.u FROM db.main.typed t JOIN other.main.items i ON t.id = i.id WHERE i.id = 2";
        let rows = local.query(sql, SqlDialect::DuckDb).await.unwrap_or_else(|e| panic!("{}", said(&e)));
        let read = Columns::of_table(&rows.schema);
        let types: Vec<&Type> = read.iter().map(|column| &column.data_type).collect();
        assert_eq!(types, [&Type::Json, &Type::Uuid]);
        assert_eq!(rows.count(), 1);
    });
}

#[test]
fn dates_are_truncated() {
    run(async {
        let served =
            serving([("a", open(&Arc::new(Memory::new(&three())))), ("b", open(&Arc::new(Memory::new(&three()))))]);
        let local = local(&served);
        let day = "to_timestamp(1706572800 + 86400 * i.id)";
        for (sql, expected) in [
            (format!("SELECT date_trunc('month', {day}) FROM a.main.items i WHERE i.id = 3"), "2024-02-01T00:00:00"),
            (
                format!(
                    "SELECT count(*) FROM a.main.items i WHERE date_trunc('month', {day}) = TIMESTAMP '2024-02-01'"
                ),
                "2",
            ),
            (format!("SELECT count(*) FROM a.main.items i GROUP BY date_trunc('month', {day}) ORDER BY 1 DESC"), "2,1"),
            (
                format!(
                    "SELECT date_trunc('month', {day}) FROM a.main.items i JOIN b.main.items j ON i.id = j.id \
                     WHERE j.id = 1"
                ),
                "2024-01-01T00:00:00",
            ),
        ] {
            assert_eq!(one(&local, &sql).await, expected, "{sql}");
        }
    });
}

#[test]
fn operators_and_functions_run() {
    run(async {
        let served = serving([("db", open(&Arc::new(Memory::new(&three()))))]);
        let local = local(&served);
        for (sql, expected) in [
            ("SELECT id % 2 FROM db.main.items WHERE id = 3", "1"),
            ("SELECT -id FROM db.main.items WHERE id = 3", "-3"),
            ("SELECT name || cat FROM db.main.items WHERE id = 1", "ax"),
            ("SELECT count(*) FROM db.main.items WHERE name ILIKE 'A%'", "1"),
            ("SELECT count(*) FROM db.main.items WHERE name ~ '[ab]'", "2"),
            ("SELECT log(2, price) FROM db.main.items WHERE id = 1", "0.0"),
            ("SELECT sqrt(price + 1) FROM db.main.items WHERE id = 3", "2.0"),
            ("SELECT median(price) FROM db.main.items", "2.0"),
        ] {
            assert_eq!(one(&local, sql).await, expected, "{sql}");
        }
    });
}

#[test]
fn functions_that_tell_of_the_server_are_refused() {
    run(async {
        let served = serving([("db", open(&Arc::new(Memory::new(&three()))))]);
        for call in ["input_file_name()", "file_row_index()"] {
            let read = format!("SELECT {call} FROM db.main.items");
            let write = format!("DELETE FROM db.main.items WHERE {call} IS NOT NULL");
            for (dialect, says) in [(SqlDialect::DataFusion, "the function"), (SqlDialect::DuckDb, "does not exist")] {
                let refused = local(&served).query(&read, dialect).await.map(|_| ()).unwrap_err();
                assert!(refused.message.contains(says), "{call}: {}", refused.message);
                let refused = local(&served).execute(&write, dialect).await.unwrap_err();
                assert!(refused.message.contains(says), "{call}: {}", refused.message);
            }
        }
    });
}

/// `duck.main.t(ts TIMESTAMP, n BIGINT, name VARCHAR)`, of three rows.
async fn in_duckdb() -> Arc<dyn Provider> {
    use n6k_fusion_provider_duckdb::{DuckDb, DuckDbProvider, Settings};
    let db = DuckDb::open(&Settings::default()).unwrap();
    let made = "CREATE TABLE t (ts TIMESTAMP, n BIGINT, name VARCHAR);
                INSERT INTO t VALUES ('2024-01-05 10:20:30', 1, 'a'), ('2024-01-20', 2, 'b'), ('2024-03-01', 3, 'c')";
    db.connection().unwrap().execute_batch(made).unwrap();
    let provider = DuckDbProvider::open(db, None).await.unwrap();
    assert_eq!(provider.set_grants(everything()).await.unwrap(), []);
    Arc::new(provider)
}

#[test]
fn functions_of_duckdbs_alone_run_in_it() {
    run(async {
        let served = serving([("duck", in_duckdb().await), ("db", open(&Arc::new(Memory::new(&three()))))]);
        for (sql, expected) in [
            ("SELECT date_trunc('month', ts) FROM duck.main.t WHERE n = 1", "2024-01-01T00:00:00"),
            ("SELECT strftime(ts, '%Y/%m') FROM duck.main.t WHERE n = 3", "2024/03"),
            ("SELECT count(*) FROM duck.main.t WHERE strftime(ts, '%Y/%m') = '2024/01'", "2"),
            ("SELECT date_diff('day', TIMESTAMP '2024-01-01', ts) FROM duck.main.t WHERE n = 2", "19"),
            ("SELECT date_diff('month', DATE '2023-12-01', ts) FROM duck.main.t WHERE n = 3", "3"),
            ("SELECT year(ts) + n FROM duck.main.t WHERE n = 2", "2026"),
            ("SELECT arg_max(name, ts) FROM duck.main.t", "c"),
            // What is left of it runs over DuckDB's rows.
            (
                "SELECT i.name FROM (SELECT n, strftime(ts, '%m') AS m FROM duck.main.t) t \
                 JOIN db.main.items i ON i.id = t.n WHERE t.m = '03'",
                "c",
            ),
        ] {
            assert_eq!(one(&local(&served), sql).await, expected, "{sql}");
        }
    });
}

#[test]
fn functions_of_duckdbs_alone_run_nowhere_else() {
    run(async {
        let served = serving([("duck", in_duckdb().await), ("db", open(&Arc::new(Memory::new(&three()))))]);
        let sql = "SELECT strptime(t.name, i.name) FROM duck.main.t JOIN db.main.items i ON i.id = t.n";
        let refused = refusal(&local(&served), sql).await;
        assert!(refused.contains("strptime runs only in duck"), "{refused}");
        let served = serving([("db", open(&Arc::new(Memory::new(&three()))))]);
        let refused = refusal(&local(&served), "SELECT regexp_extract(name, 'a') FROM db.main.items").await;
        assert!(refused.contains("db does not serve the function regexp_extract"), "{refused}");
        let refused = refusal(&local(&served), "SELECT year(name) FROM db.main.items").await;
        assert!(refused.contains("there is no function year(VARCHAR)"), "{refused}");
    });
}

fn committing(served: &Arc<Served>) -> Local {
    local(served).with_autocommit()
}

async fn ran(local: &Local, sql: &str) -> Vec<String> {
    let script = local.run(sql, SqlDialect::DuckDb).await;
    assert!(script.error.is_none(), "{sql}: {}", said(script.error.as_ref().unwrap()));
    shape(&script.ran)
}

const FAILS: &str = "SELECT CAST(name AS BIGINT) FROM items";

#[test]
fn autocommit_commits_each_statement() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", open(&memory))]);
        let local = committing(&served);
        assert_eq!(count(&local, "DELETE FROM items WHERE id = 1").await, 1);
        assert_eq!(memory.stored(), three()[1..]);
        assert_eq!(count(&local, "DELETE FROM items WHERE id = 2").await, 1);
        assert_eq!(memory.stored(), three()[2..]);
        local.rollback().await;
        local.commit().await.map_err(|e| e.message).unwrap();
        assert_eq!(rows(&local, "SELECT * FROM items").await, three()[2..]);
    });
}

#[test]
fn autocommit_goes_on_after_an_error() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", open(&memory))]);
        let local = committing(&served);
        for sql in ["SELECT * FROM nothing", FAILS] {
            refusal(&local, sql).await;
            assert_eq!(rows(&local, "SELECT * FROM items WHERE id = 1").await, three()[..1], "{sql}");
            local.commit().await.map_err(|e| e.message).unwrap();
        }
        let script = local
            .run(
                &format!("DELETE FROM items WHERE id = 1; {FAILS}; DELETE FROM items WHERE id = 2"),
                SqlDialect::DuckDb,
            )
            .await;
        assert_eq!(shape(&script.ran), ["delete 1"]);
        assert!(script.error.is_some());
        assert_eq!(memory.stored(), three()[1..]);
        assert_eq!(ran(&local, "SELECT * FROM items").await, ["rows 2"]);
    });
}

#[test]
fn autocommit_goes_on_after_a_statement_no_one_waits_for() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", open(&memory))]);
        let local = committing(&served);
        drop(local.query("SELECT * FROM items", SqlDialect::DuckDb).now_or_never());
        assert_eq!(rows(&local, "SELECT * FROM items").await, three());
    });
}

#[test]
fn begin_holds_until_it_is_ended() {
    run(async {
        for (end, left) in [("COMMIT", 1), ("ROLLBACK", 0)] {
            let memory = Arc::new(Memory::new(&three()));
            let served = serving([("db", open(&memory))]);
            let local = committing(&served);
            assert_eq!(ran(&local, "BEGIN; DELETE FROM items WHERE id = 1").await, ["begin", "delete 1"]);
            assert_eq!(memory.stored(), three(), "{end}");
            assert_eq!(ran(&local, end).await, [end.to_lowercase()]);
            assert_eq!(memory.stored(), three()[left..], "{end}");
            assert_eq!(count(&local, "DELETE FROM items WHERE id = 3").await, 1);
            assert_eq!(memory.stored(), three()[left..2], "{end}");
        }
    });
}

#[test]
fn begin_is_ended_by_a_method_too() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", open(&memory))]);
        let local = committing(&served);
        ran(&local, "BEGIN; DELETE FROM items WHERE id = 1").await;
        local.rollback().await;
        assert_eq!(memory.stored(), three());
        ran(&local, "BEGIN; DELETE FROM items WHERE id = 1").await;
        local.commit().await.map_err(|e| e.message).unwrap();
        assert_eq!(memory.stored(), three()[1..]);
        ran(&local, "BEGIN; DELETE FROM items WHERE id = 2").await;
        drop(local);
        assert_eq!(memory.stored(), three()[1..]);
    });
}

#[test]
fn an_error_within_begin_holds_until_rollback() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", open(&memory))]);
        let local = committing(&served);
        let script = local.run(&format!("BEGIN; DELETE FROM items WHERE id = 1; {FAILS}"), SqlDialect::DuckDb).await;
        assert!(script.error.is_some());
        let refused = refusal(&local, "SELECT * FROM items").await;
        assert!(refused.contains("rolled back"), "{refused}");
        assert_eq!(ran(&local, "ROLLBACK; SELECT * FROM items").await, ["rollback", "rows 3"]);
        assert_eq!(count(&local, "DELETE FROM items WHERE id = 1").await, 1);
        assert_eq!(memory.stored(), three()[1..]);
    });
}

#[test]
fn one_that_fails_undoes_no_other() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", open(&memory))]);
        let local = committing(&served);
        for id in 10..40 {
            let insert = format!("INSERT INTO items VALUES ({id}, 'n', 1.0, 'x')");
            let (written, failed) =
                tokio::join!(local.execute(&insert, SqlDialect::DuckDb), local.query(FAILS, SqlDialect::DuckDb));
            assert_eq!(written.map_err(|e| e.message).unwrap(), 1);
            assert!(failed.is_err());
            assert!(memory.stored().iter().any(|row| row.0 == id), "{id}");
        }
    });
}

async fn planned(local: &Local, plan: &Json) -> Ran {
    local.run_plan(&plan.to_string()).await.unwrap_or_else(|e| panic!("{}", said(&e)))
}

async fn plan_refusal(local: &Local, plan: &str) -> String {
    said(&local.run_plan(plan).await.err().unwrap_or_else(|| panic!("{plan} ran")))
}

#[test]
fn a_clients_plans_run() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", open(&memory))]);
        let local = local(&served);
        let Ran::Rows(read) = planned(&local, &fixture("scan")).await else { panic!("a write") };
        assert_eq!(memory::rows(&read.batches), three());
        let ran = planned(&local, &captured("update", &[])).await;
        assert_eq!(shape(&[ran]), ["update 1"]);
        assert_eq!(memory.stored(), three());
        local.rollback().await;
        planned(&local, &captured("update", &[])).await;
        local.commit().await.map_err(|e| e.message).unwrap();
        assert_eq!(memory.stored()[1], row(2, "b", 3.0, "y"));
    });
}

#[test]
fn a_plan_may_return_what_it_writes() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", open(&memory))]);
        let local = committing(&served);
        let types = ["i64", "string", "fp64", "string"].map(nullable_type);
        let returning = [("returning", json!(["id", "name", "price", "cat"])), ("returningTypes", json!(types))];
        let ran = planned(&local, &captured("update", &returning)).await;
        let Ran::Rows(rows) = ran else { panic!("a count") };
        assert_eq!(memory::rows(&rows.batches), [row(2, "b", 3.0, "y")]);
        assert_eq!(rows.schema.field(2).name(), "price");
        assert_eq!(memory.stored()[1], row(2, "b", 3.0, "y"));
    });
}

#[test]
fn a_plan_keeps_to_grants() {
    run(async {
        let grants = vec![GrantSpec::new("main", "items", "select", Some("cat = 'x'"))];
        let served = serving([("db", granted(&Arc::new(Memory::new(&three())), grants))]);
        let local = committing(&served);
        let Ran::Rows(read) = planned(&local, &fixture("scan")).await else { panic!("a write") };
        assert_eq!(read.count(), 2);
        for plan in [captured("update", &[]), all_of(&["db", "main", "hidden"])] {
            let refused = plan_refusal(&local, &plan.to_string()).await;
            assert!(refused.starts_with("Permission"), "{refused}");
        }
    });
}

#[test]
fn plans_that_cannot_run_are_refused_and_roll_back() {
    run(async {
        let mut two = fixture("scan");
        let relation = two["relations"][0].clone();
        two["relations"].as_array_mut().unwrap().push(relation);
        let deep = format!("{}{}", "[".repeat(100_000), "]".repeat(100_000));
        for (plan, why) in [
            (captured("insert", &[]).to_string(), "waits for rows"),
            (two.to_string(), "one relation"),
            ("{\"relations\": []}".to_owned(), "one relation"),
            ("SELECT 1".to_owned(), "plan"),
            (deep, "deeper than"),
        ] {
            let memory = Arc::new(Memory::new(&three()));
            let served = serving([("db", open(&memory))]);
            let own = local(&served);
            count(&own, "DELETE FROM items WHERE id = 1").await;
            let refused = plan_refusal(&own, &plan).await;
            assert!(refused.contains(why), "{refused}");
            assert!(refusal(&own, "SELECT * FROM items").await.contains("rolled back"), "{why}");
            own.rollback().await;
            assert_eq!(rows(&own, "SELECT * FROM items").await, three(), "{why}");

            let each = committing(&served);
            plan_refusal(&each, &plan).await;
            assert_eq!(count(&each, "DELETE FROM items WHERE id = 1").await, 1, "{why}");
        }
    });
}

#[test]
fn a_plan_of_many_databases_names_its_own() {
    run(async {
        let of = |rows: &[Row]| open(&Arc::new(Memory::new(rows)));
        let served = serving([("a", of(&three())), ("b", of(&three()[..1]))]);
        let local = committing(&served);
        let refused = plan_refusal(&local, &captured("update", &[]).to_string()).await;
        assert!(refused.contains("which database main.items is of"), "{refused}");
        let Ran::Rows(read) = planned(&local, &all_of(&["b", "main", "items"])).await else { panic!("a write") };
        assert_eq!(read.count(), 1);
        assert_eq!(shape(&[planned(&local, &captured("update", &[("catalog", "a".into())])).await]), ["update 1"]);
    });
}

#[test]
fn what_is_compiled_runs_as_its_sql() {
    run(async {
        for sql in [
            "SELECT id AS \"My Id\", price * 2.3636507977497114e0 AS p FROM items WHERE price < 1e999 ORDER BY id DESC",
            "INSERT INTO items VALUES (4, 'd', 2.3636507977497114, 'z'), (5, NULL, 1e999, NULL)",
            "INSERT INTO items (id, price) SELECT id + 10, -1e999 FROM items WHERE cat = 'x'",
            "INSERT INTO items DEFAULT VALUES",
            "UPDATE items SET price = price / 3, name = upper(name) || '!' WHERE cat = 'x' AND id <> 3",
            "UPDATE items SET cat = NULL",
            "DELETE FROM items WHERE name IN ('a', 'c') OR price IS NULL",
            "DELETE FROM items",
        ] {
            let mut gave = Vec::new();
            for by_plan in [false, true] {
                let memory = Arc::new(Memory::new(&three()));
                let served = serving([("db", open(&memory))]);
                let local = committing(&served);
                let ran = if by_plan {
                    let plan =
                        local.compile(sql, SqlDialect::DuckDb).await.unwrap_or_else(|e| panic!("{sql}: {}", said(&e)));
                    assert_eq!(memory.stored(), three(), "{sql}");
                    local.run_plan(&plan).await
                } else {
                    let mut script = local.run(sql, SqlDialect::DuckDb).await;
                    script.error.map_or_else(|| Ok(script.ran.remove(0)), Err)
                };
                let ran = match ran {
                    Ok(Ran::Rows(rows)) => format!("{:?} {:?}", rows.schema, rows.batches),
                    Ok(ran) => shape(&[ran]).remove(0),
                    Err(e) => said(&e),
                };
                gave.push(format!("{ran} {:?}", memory.stored()));
            }
            assert_eq!(gave[0], gave[1], "{sql}");
        }
    });
}

#[test]
fn what_has_no_plan_is_refused_and_ends_nothing() {
    run(async {
        let grants = ["select", "delete"].map(|verb| GrantSpec::new("main", "items", verb, None)).to_vec();
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", granted(&memory, grants))]);
        let local = local(&served);
        count(&local, "DELETE FROM items WHERE id = 1").await;
        for (sql, why) in [
            ("SELECT * FROM information_schema.tables", "metadata"),
            ("DESCRIBE items", "metadata"),
            ("SELECT * FROM range(3)", "generate_series or range"),
            ("INSERT INTO items (id) SELECT * FROM range(3)", "generate_series or range"),
            ("SELECT * FROM hidden", "hidden"),
            ("SELECT 1; SELECT 2", "more than one statement"),
            ("BEGIN", ""),
            ("SELEC 1", ""),
        ] {
            let refused = said(&local.compile(sql, SqlDialect::DuckDb).await.expect_err(sql));
            assert!(refused.contains(why), "{sql}: {refused}");
        }
        local.commit().await.map_err(|e| e.message).unwrap();
        assert_eq!(memory.stored(), three()[1..]);
    });
}
