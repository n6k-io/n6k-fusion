//! SQL that asks what is served, rather than for rows of it.

mod asking;

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use n6k_fusion_common::context::Context;
use n6k_fusion_common::memory::ServerMemory;
use n6k_fusion_common::types::Columns;
use n6k_fusion_crossing::frame::*;
use n6k_fusion_host_sql::Local;
use n6k_fusion_protocol::provider::{Error, GrantSpec, Provider};
use n6k_fusion_scan::{Expr, Scanned, ScannedRows, Source, SourceTable};
use n6k_fusion_serving::served::Served;
use n6k_fusion_serving::sql::SqlDialect;
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{holding, row};
use n6k_fusion_testing::{assert_memory_released, run, run_paused, serving, serving_within};
use tokio::runtime::Handle;

use asking::{answer, ask, joined, query, refused};

/// Tables that no one may read: metadata is not theirs to answer.
struct Unread(Vec<SourceTable>);

#[async_trait]
impl Source for Unread {
    fn tables(&self) -> Vec<SourceTable> {
        self.0.clone()
    }

    async fn scan(
        &self,
        _: &str,
        table: &str,
        _: &[String],
        _: &[Expr],
        _: Option<&Expr>,
    ) -> Result<ScannedRows, Error> {
        Err(Error::invalid(format!("{table} was read")))
    }
}

fn table(schema: &str, name: &str, keys: &[&str], columns: &[(&str, &str, bool)]) -> SourceTable {
    let field = |(name, of, nullable): &(&str, &str, bool)| match *of {
        "?" => Field::new(*name, DataType::Decimal128(10, -2), *nullable),
        of => of.parse::<n6k_fusion_common::types::Type>().unwrap().field(name, *nullable),
    };
    SourceTable {
        schema: schema.to_owned(),
        name: name.to_owned(),
        columns: Columns::of_table(&Schema::new(columns.iter().map(field).collect::<Vec<_>>())),
        primary_keys: keys.iter().map(|key| (*key).to_owned()).collect(),
        unique_keys: Vec::new(),
        row_ids: false,
        verbs: vec!["select".to_owned()],
        reading_can_fail: false,
        comment: None,
    }
}

async fn unread(tables: Vec<SourceTable>, grants: Vec<GrantSpec>) -> Arc<dyn Provider> {
    let provider = Scanned::new(Arc::new(Unread(tables)));
    assert_eq!(provider.set_grants(grants).await.unwrap(), []);
    Arc::new(provider)
}

/// `a`, with `main.dt`, `main.pair` and `other.far`, and `main.hidden` which is not granted; and `b`, with `main.items`.
async fn two() -> Arc<Served> {
    let mut dt = table(
        "main",
        "dt",
        &["id"],
        &[
            ("id", "INTEGER", true),
            ("name", "VARCHAR", false),
            ("mood", "ENUM('ok', 'it''s')", true),
            ("tags", "VARCHAR[]", true),
            ("odd", "?", true),
        ],
    );
    dt.unique_keys = vec![vec!["name".to_owned()]];
    dt.comment = Some("of dates".to_owned());
    let tables = vec![
        dt,
        table("main", "pair", &["l", "r"], &[("l", "BIGINT", false), ("r", "DATE", false)]),
        table("other", "far", &[], &[("x", "DOUBLE", true)]),
        table("main", "hidden", &[], &[("secret", "VARCHAR", true)]),
    ];
    let grants =
        [("main", "dt"), ("main", "pair"), ("other", "far")].map(|(s, t)| GrantSpec::new(s, t, "select", None));
    let a = unread(tables, grants.to_vec()).await;
    serving([("a", a), ("b", holding(&[row(1, "a", 1.0, "x")]))])
}

/// Each row, its values apart by `|`.
fn lines(batches: &[RecordBatch]) -> Vec<String> {
    let options = FormatOptions::default().with_null("NULL");
    let of = |batch: &RecordBatch| {
        let columns: Vec<_> =
            batch.columns().iter().map(|column| ArrayFormatter::try_new(column, &options).unwrap()).collect();
        let line = |at| columns.iter().map(|column| column.value(at).to_string()).collect::<Vec<_>>().join("|");
        (0..batch.num_rows()).map(line).collect::<Vec<_>>()
    };
    batches.iter().flat_map(of).collect()
}

async fn asked(client: &mut Client, sql: &str) -> Vec<String> {
    lines(&query(client, sql).await)
}

fn names(batches: &[RecordBatch]) -> Vec<String> {
    batches[0].schema().fields().iter().map(|field| field.name().clone()).collect()
}

fn quoted(sql: &str) -> String {
    format!("'{}'", sql.replace('\'', "''"))
}

#[test]
fn tables_are_listed() {
    run(async {
        let mut client = joined(&two().await, &["a", "b"]).await;
        let listed = "SELECT table_catalog AS catalog, table_schema AS schema, table_name AS name
     FROM information_schema.tables
     WHERE table_schema NOT IN ('information_schema', 'pg_catalog')
     ORDER BY table_catalog, table_schema, table_name";
        let rows = query(&mut client, listed).await;
        assert_eq!(names(&rows), ["catalog", "schema", "name"]);
        let all = lines(&rows);
        assert_eq!(all[..3], ["a|main|dt", "a|main|pair", "a|other|far"]);
        assert!(all[3..].iter().all(|line| line.starts_with("b|main|")), "{all:?}");
        assert!(!all.contains(&"a|main|hidden".to_owned()));

        let whole = query(&mut client, "SELECT * FROM b.information_schema.tables WHERE table_name = 'dt'").await;
        assert_eq!(whole[0].num_columns(), 13);
        assert_eq!(lines(&whole), ["a|main|dt|BASE TABLE|NULL|NULL|NULL|NULL|NULL|NO|NO|NULL|of dates"]);
        let counted = "SELECT count(*) FROM information_schema.tables WHERE tables.table_catalog = 'a'";
        assert_eq!(asked(&mut client, counted).await, ["3"]);
        let twice = "SELECT x.table_name FROM information_schema.tables x JOIN information_schema.tables y
            ON x.table_name = y.table_name WHERE x.table_catalog = 'a' AND y.table_schema = 'other'";
        assert_eq!(asked(&mut client, twice).await, ["far"]);
    });
}

#[test]
fn a_served_table_is_not_shadowed() {
    run(async {
        let own = table("information_schema", "tables", &[], &[("x", "DOUBLE", true)]);
        let grants = vec![GrantSpec::new("information_schema", "tables", "select", None)];
        let served = serving([("a", unread(vec![own], grants).await)]);
        let mut client = joined(&served, &["a"]).await;
        let (_, message) = refused(&mut client, OP_QUERY, "SELECT * FROM information_schema.tables").await;
        assert!(message.contains("was read"), "{message}");
    });
}

#[test]
fn a_table_is_described() {
    run(async {
        let mut client = joined(&two().await, &["a"]).await;
        for sql in ["DESCRIBE dt", "DESC main.dt", "DESCRIBE a.main.dt", "describe \"a\".\"main\".\"dt\";"] {
            let rows = query(&mut client, sql).await;
            assert_eq!(names(&rows), ["column_name", "column_type", "null", "key", "default", "extra"]);
            let told = [
                "id|INTEGER|NO|PRI|NULL|NULL",
                "name|VARCHAR|NO|UNI|NULL|NULL",
                "mood|ENUM('ok', 'it''s')|YES|NULL|NULL|NULL",
                "tags|VARCHAR[]|YES|NULL|NULL|NULL",
                "odd|n6k_unsupported|YES|NULL|NULL|NULL",
            ];
            assert_eq!(lines(&rows), told, "{sql}");
        }
        let hidden = refused(&mut client, OP_QUERY, "DESCRIBE hidden").await;
        let nope = refused(&mut client, OP_QUERY, "DESCRIBE nope").await;
        assert_eq!(hidden.0, "PermissionException");
        assert_eq!(hidden.1.replace("hidden", "nope"), nope.1);
    });
}

fn describes(catalog: &str, schema: &str, table: &str) -> String {
    format!(
        "SELECT columns, primary_key, verbs, enums FROM n6k_table_describe('{catalog}', schema := '{schema}', \"table\" := '{table}')"
    )
}

#[test]
fn a_table_is_described_in_a_row() {
    run(async {
        let mut client = joined(&two().await, &["a"]).await;
        let rows = query(&mut client, &describes("a", "main", "dt")).await;
        assert_eq!(names(&rows), ["columns", "primary_key", "verbs", "enums"]);
        let line = lines(&rows).remove(0);
        for part in [
            "{name: id, type: INTEGER, nullable: false, default: NULL}",
            "{name: tags, type: VARCHAR[], nullable: true, default: NULL}",
            "|[id]|[select]|{mood: [ok, it's]}",
        ] {
            assert!(line.contains(part), "{line}");
        }
        assert!(matches!(rows[0].schema().field(3).data_type(), DataType::Map(..)));

        let pair = lines(&query(&mut client, &describes("a", "main", "pair")).await).remove(0);
        assert!(pair.ends_with("|[l, r]|[select]|{}"), "{pair}");
        assert!(asked(&mut client, &describes("a", "other", "far")).await[0].ends_with("|[]|[select]|{}"));
        let by_default = "SELECT verbs FROM n6k_table_describe('b', \"table\" := 'items')";
        assert!(asked(&mut client, by_default).await[0].contains("insert"));

        let hidden = refused(&mut client, OP_QUERY, &describes("a", "main", "hidden")).await;
        let nope = refused(&mut client, OP_QUERY, &describes("a", "main", "nope")).await;
        assert_eq!(hidden.1.replace("hidden", "nope"), nope.1);
        refused(&mut client, OP_QUERY, &describes("zz", "main", "dt")).await;
        let (_, message) = refused(&mut client, OP_QUERY, "SELECT * FROM n6k_table_describe('a')").await;
        assert!(message.contains("table"), "{message}");
    });
}

#[test]
fn constants_are_of_the_session() {
    run(async {
        let mut client = joined(&two().await, &["a", "b"]).await;
        let current = "SELECT current_database() AS db, current_schema() AS sch";
        assert_eq!(asked(&mut client, current).await, ["a|main"]);
        ask(&mut client, (2, 1), OP_QUERY, current);
        assert_eq!(lines(&answer(&mut client, (2, 1)).await.unwrap().0), ["b|main"]);
        let version = format!("n6k-fusion {}", env!("CARGO_PKG_VERSION"));
        assert_eq!(asked(&mut client, "SELECT version() AS version").await, [version]);
        assert_eq!(
            names(&query(&mut client, "SELECT version(), Current_Schema()").await),
            ["version()", "current_schema()"]
        );
        assert_eq!(asked(&mut client, "SELECT id FROM b.main.items WHERE current_database() = 'a'").await, ["1"]);
    });
}

#[test]
fn statements_are_split() {
    run(async {
        let mut client = joined(&two().await, &["a"]).await;
        for (sql, split) in [
            ("SELECT 1; SELECT 2; SELECT 3;", &["1|SELECT 1|SELECT", "2|SELECT 2|SELECT", "3|SELECT 3|SELECT"][..]),
            ("SELECT 42", &["1|SELECT 42|SELECT"]),
            ("SELECT 'a;b;c'", &["1|SELECT 'a;b;c'|SELECT"]),
            (
                "SELECT 1; INSERT INTO t VALUES (1); DELETE FROM t",
                &["1|SELECT 1|SELECT", "2|INSERT INTO t VALUES (1)|INSERT", "3|DELETE FROM t|DELETE"],
            ),
            ("   SELECT 1   ;   SELECT 2   ", &["1|SELECT 1|SELECT", "2|SELECT 2|SELECT"]),
            ("", &[]),
            ("   ", &[]),
            (" ;; -- no; more\n ; /* a;b */", &[]),
            ("SELECT 'é',\n  \";\" ;\nFROM t", &["1|SELECT 'é',\n  \";\"|SELECT", "2|FROM t|SELECT"]),
            (
                "with a AS (SELECT 1) insert into t SELECT * FROM a; WITH a AS (DELETE FROM t) SELECT 1",
                &[
                    "1|with a AS (SELECT 1) insert into t SELECT * FROM a|INSERT",
                    "2|WITH a AS (DELETE FROM t) SELECT 1|SELECT",
                ],
            ),
            (
                "BEGIN; PIVOT t ON a; ATTACH 'x' AS y",
                &["1|BEGIN|TRANSACTION", "2|PIVOT t ON a|SELECT", "3|ATTACH 'x' AS y|ATTACH"],
            ),
        ] {
            let of = quoted(sql);
            let sent = format!("SELECT * FROM n6k_split_statements({of}) ORDER BY ordinality");
            assert_eq!(asked(&mut client, &sent).await, split, "{sql}");
        }
        let sent = "SELECT statement, statement_type FROM n6k_split_statements('SELECT 1') ORDER BY ordinality";
        assert_eq!(asked(&mut client, sent).await, ["SELECT 1|SELECT"]);
        let counted = "SELECT count(*) FROM n6k_split_statements('SELECT 1; SELECT 2')";
        assert_eq!(asked(&mut client, counted).await, ["2"]);
    });
}

#[test]
fn the_tables_of_sql_are_told() {
    run(async {
        let mut client = joined(&two().await, &["a"]).await;
        for (sql, tables) in [
            ("SELECT * FROM foo", &["NULL|NULL|foo|base_table|select"][..]),
            ("SELECT * FROM main.bar", &["a|main|bar|base_table|select"]),
            ("SELECT * FROM other.bar", &["a|other|bar|base_table|select"]),
            ("SELECT * FROM page_db.foo", &["NULL|page_db|foo|base_table|select"]),
            ("SELECT * FROM b.foo", &["b|NULL|foo|base_table|select"]),
            ("SELECT * FROM mydb.myschema.bar", &["mydb|myschema|bar|base_table|select"]),
            (
                "SELECT * FROM todos JOIN users ON todos.uid = users.id",
                &["NULL|NULL|todos|base_table|select", "NULL|NULL|users|base_table|select"],
            ),
            ("INSERT INTO foo VALUES (1, 2, 3)", &["NULL|NULL|foo|base_table|insert"]),
            (
                "INSERT INTO foo SELECT * FROM bar",
                &["NULL|NULL|bar|base_table|select", "NULL|NULL|foo|base_table|insert"],
            ),
            ("UPDATE foo SET x = 1 WHERE id = 5", &["NULL|NULL|foo|base_table|update"]),
            ("DELETE FROM foo WHERE id = 5", &["NULL|NULL|foo|base_table|delete"]),
            (
                "SELECT * FROM a UNION ALL SELECT * FROM b",
                &["NULL|NULL|a|base_table|select", "NULL|NULL|b|base_table|select"],
            ),
            ("SELECT * FROM (SELECT * FROM inner_tbl) sub", &["NULL|NULL|inner_tbl|base_table|select"]),
            ("SELECT 1", &[]),
            ("SELECT * FROM foo f1 JOIN foo f2 ON f1.id = f2.id", &["NULL|NULL|foo|base_table|select"]),
            ("INSERT INTO t SELECT * FROM t", &["NULL|NULL|t|base_table|insert", "NULL|NULL|t|base_table|select"]),
            (
                "UPDATE foo SET x = bar.x FROM bar WHERE foo.id = bar.id",
                &["NULL|NULL|bar|base_table|select", "NULL|NULL|foo|base_table|update"],
            ),
            ("WITH cte AS (SELECT * FROM page_db.bar) SELECT * FROM cte", &["NULL|page_db|bar|base_table|select"]),
            ("SELECT * FROM duckdb_tables()", &["NULL|NULL|duckdb_tables|table_function|select"]),
            ("SELECT * FROM b.some_fn(1)", &["b|NULL|some_fn|table_function|select"]),
            ("SELECT * FROM page_db.some_fn(1)", &["NULL|page_db|some_fn|table_function|select"]),
            ("SELECT * FROM \"weird.name\"", &["NULL|NULL|weird.name|base_table|select"]),
            ("CREATE TABLE reports (id INT)", &["NULL|NULL|reports|base_table|create"]),
            ("CREATE TABLE r AS SELECT * FROM s", &["NULL|NULL|r|base_table|create", "NULL|NULL|s|base_table|select"]),
            ("CREATE VIEW v AS SELECT * FROM t", &["NULL|NULL|t|base_table|select", "NULL|NULL|v|base_table|create"]),
            ("DROP TABLE old_data", &["NULL|NULL|old_data|base_table|drop"]),
            ("ALTER TABLE users ADD COLUMN email VARCHAR", &["NULL|NULL|users|base_table|alter"]),
            ("DESCRIBE foo", &["NULL|NULL|foo|base_table|select"]),
            ("DESCRIBE mydb.myschema.bar", &["mydb|myschema|bar|base_table|select"]),
            ("DESCRIBE (SELECT * FROM inner_tbl)", &["NULL|NULL|inner_tbl|base_table|select"]),
            ("SUMMARIZE foo", &["NULL|NULL|foo|base_table|select"]),
            ("SHOW TABLES", &[]),
            ("ATTACH 'n6k://x' AS y (TYPE n6k)", &[]),
            ("CREATE SECRET (TYPE n6k, TOKEN 'sesame')", &[]),
            ("FROM foo", &["NULL|NULL|foo|base_table|select"]),
            ("SELECT count(*) FILTER (id > 1) FROM foo", &["NULL|NULL|foo|base_table|select"]),
            ("SELECT DISTINCT ON (id) filter([id, 5], lambda x: x > 2) FROM foo", &["NULL|NULL|foo|base_table|select"]),
            (
                "SELECT * FROM foo PIVOT (sum(id) FILTER (flag) FOR name IN ('a', 'b'))",
                &["NULL|NULL|foo|base_table|select"],
            ),
            (
                "DELETE FROM foo USING range(2) filter (a) WHERE foo.id = filter.a",
                &["NULL|NULL|foo|base_table|delete", "NULL|NULL|range|table_function|select"],
            ),
            ("SELECT filter([1, 2], x -> x > 1) FROM foo", &["NULL|NULL|foo|base_table|select"]),
            ("SELECT filter.a FROM some_fn(1) filter (a)", &["NULL|NULL|some_fn|table_function|select"]),
            ("SELECT filter.a FROM b.some_fn(1) filter (a)", &["b|NULL|some_fn|table_function|select"]),
            ("SELECT * FROM l POSITIONAL JOIN r", &["NULL|NULL|l|base_table|select", "NULL|NULL|r|base_table|select"]),
        ] {
            let of = quoted(sql);
            let sent = format!(
                "SELECT catalog, schema, table_name, ref_type, privilege_type FROM n6k_parse_sql_get_tables({of})
                 ORDER BY table_name, privilege_type"
            );
            assert_eq!(asked(&mut client, &sent).await, tables, "{sql}");
        }
        let (_, message) = refused(&mut client, OP_QUERY, "SELECT * FROM n6k_parse_sql_get_tables('SELEC 1')").await;
        assert!(message.contains("SELEC"), "{message}");
    });
}

#[test]
fn what_is_not_metadata_is_refused() {
    run(async {
        let mut client = joined(&two().await, &["b"]).await;
        for (sql, says) in [
            ("SELECT * FROM information_schema.tables, items", "metadata"),
            ("SELECT * FROM items WHERE name IN (SELECT table_name FROM information_schema.tables)", "metadata"),
            ("INSERT INTO items (name) SELECT table_name FROM information_schema.tables", "metadata"),
            ("SELECT * FROM n6k_split_statements(upper('x'))", "text"),
            ("SELECT * FROM n6k_split_statements()", "n6k_split_statements"),
            ("SELECT * FROM n6k_split_statements('x', y := 'z')", "n6k_split_statements"),
            ("SELECT * FROM read_csv('/etc/passwd')", "read_csv"),
            ("SELECT * FROM zz.information_schema.tables", "zz"),
            ("DESCRIBE SELECT 1", "DESCRIBE"),
            ("SELECT * FROM n6k_split_statements('SELECT ''')", ""),
        ] {
            let (_, message) = refused(&mut client, OP_QUERY, sql).await;
            assert!(message.contains(says), "{sql}: {message}");
        }
        for sql in ["DESCRIBE items", "SELECT * FROM information_schema.tables"] {
            assert!(refused(&mut client, OP_EXEC, sql).await.1.contains("QUERY"));
        }
    });
}

#[test]
fn survives_hostile_text() {
    run_paused(async {
        let served = serving_within(ServerMemory::new(8 << 20, 2 << 20), [("db", holding(&[row(1, "a", 1.0, "x")]))]);
        let mut client = joined(&served, &["db"]).await;
        for text in [
            format!("SELECT {}1{}", "(".repeat(10_000), ")".repeat(10_000)),
            format!("SELECT 1{}", " + 1".repeat(10_000)),
            format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(3_000)),
            ";".repeat(20_000),
            "SELECT 1;".repeat(3_000),
        ] {
            for function in ["n6k_parse_sql_get_tables", "n6k_split_statements"] {
                ask(&mut client, (1, 1), OP_QUERY, &format!("SELECT count(*) FROM {function}('{text}')"));
                if let Err((_, message)) = answer(&mut client, (1, 1)).await {
                    assert!(!message.contains("failed on this statement"), "{message}");
                }
            }
        }
        let long = format!("SELECT * FROM n6k_split_statements('{}')", "a".repeat(100_000));
        assert_eq!(refused(&mut client, OP_QUERY, &long).await.0, "OutOfMemoryException");
        client.still_answers().await;
        assert_memory_released(&served).await;
    });
}

#[test]
fn the_host_may_ask_too() {
    run(async {
        let local = Local::new(two().await, Context::default(), Handle::current());
        let rows = async |sql: &str| match local.query(sql, SqlDialect::DuckDb).await {
            Ok(rows) => lines(&rows.batches),
            Err(e) => panic!("{sql}: {}", e.message),
        };
        assert_eq!(
            rows("SELECT table_name FROM information_schema.tables WHERE table_schema = 'other'").await,
            ["far"]
        );
        assert_eq!(rows("DESCRIBE a.other.far").await, ["x|DOUBLE|YES|NULL|NULL|NULL"]);
        let error = local.query("SELECT current_database()", SqlDialect::DuckDb).await.map(|_| ()).unwrap_err();
        assert!(error.message.contains("catalog"), "{}", error.message);
    });
}
