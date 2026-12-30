use std::sync::Arc;

use n6k_fusion_common::grants::VERBS;
use n6k_fusion_protocol::provider::{self, ErrorKind, GrantSpec, Provider as _};
use n6k_fusion_provider_duckdb::{DuckDb, DuckDbProvider, Settings};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Row, SECRET, row};
use n6k_fusion_testing::plans::{Functions, WIDTH, cast, field, filter, literal, select, table};
use n6k_fusion_testing::suite::{Makes, plan, read};

struct InDuckDb {
    db: Arc<DuckDb>,
    served: Arc<DuckDbProvider>,
}

impl Provider for InDuckDb {
    const VERBS: &[&str] = &VERBS;

    async fn make(rows: &[Row]) -> Self {
        let db = DuckDb::open(&Settings::default()).unwrap();
        let connection = db.connection().unwrap();
        connection
            .execute_batch(
                "CREATE TABLE main.items (id BIGINT PRIMARY KEY, name VARCHAR, price DOUBLE, cat VARCHAR);
                 CREATE TABLE main.hidden (id BIGINT PRIMARY KEY, name VARCHAR, price DOUBLE, cat VARCHAR);",
            )
            .unwrap();
        for (id, name, price, cat) in rows {
            connection
                .execute("INSERT INTO main.items VALUES (?, ?, ?, ?)", duckdb::params![id, name, price, cat])
                .unwrap();
        }
        connection.execute("INSERT INTO main.hidden VALUES (1, ?, 1, 'x')", [SECRET]).unwrap();
        let served = Arc::new(DuckDbProvider::open(Arc::clone(&db), None).await.unwrap());
        Self { db, served }
    }

    fn provider(&self) -> Arc<dyn provider::Provider> {
        Arc::clone(&self.served) as _
    }

    async fn stored(&self) -> Vec<Row> {
        let connection = self.db.connection().unwrap();
        let mut statement = connection.prepare("SELECT * FROM main.items ORDER BY id").unwrap();
        let rows = statement.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))).unwrap();
        rows.collect::<Result<_, _>>().unwrap()
    }
}

n6k_fusion_testing::provider_contract!(InDuckDb);

impl Makes for InDuckDb {
    const ITEMS: &[&str] = &["main", "items"];

    async fn make(rows: &[Row], grants: Vec<GrantSpec>) -> Arc<dyn provider::Provider> {
        let made = <Self as Provider>::make(rows).await;
        assert_eq!(made.served.set_grants(grants).await.unwrap(), []);
        made.served
    }
}

mod suite {
    n6k_fusion_testing::provider_suite!(super::InDuckDb);
}

/// A grant's filter is DuckDB's own SQL, and nothing but a condition over its table.
#[test]
fn filter_ends_where_its_own_condition_does() {
    n6k_fusion_testing::run(async {
        let held = [row(1, "a", 1.0, "x"), row(2, ")", 2.0, "y")];
        let made = <InDuckDb as Provider>::make(&held).await;
        let all = || plan(table(&["main", "items"]), WIDTH, &Functions::default());
        for filter in ["cat = 'x') OR (TRUE", "cat = 'x' /*", "TRUE; DROP TABLE main.items", "nope = 1", ""] {
            let grants = vec![GrantSpec::new("main", "items", "select", Some(filter))];
            assert_eq!(made.served.set_grants(grants).await.unwrap().len(), 1, "{filter:?}");
            assert_eq!(read(&*made.served, all()).await.unwrap_err().kind, ErrorKind::Invalid, "{filter:?}");
        }
        for (filter, shown) in [("cat = 'x' -- ) OR TRUE", vec![1]), ("name = ')' OR cat = $$x$$", vec![1, 2])] {
            let grants = vec![GrantSpec::new("main", "items", "select", Some(filter))];
            assert_eq!(made.served.set_grants(grants).await.unwrap(), [], "{filter:?}");
            let ids: Vec<i64> = read(&*made.served, all()).await.unwrap().iter().map(|row| row.0).collect();
            assert_eq!(ids, shown, "{filter:?}");
        }
        assert_eq!(made.stored().await, held);
    });
}

#[test]
fn comments_are_listed() {
    n6k_fusion_testing::run(async {
        let db = DuckDb::open(&Settings::default()).unwrap();
        let sql = "CREATE TABLE t (a INTEGER, b INTEGER); COMMENT ON TABLE t IS 'a table'; COMMENT ON COLUMN t.b IS 'of t';
                   CREATE VIEW v AS SELECT a AS c FROM t; COMMENT ON VIEW v IS 'a view'; COMMENT ON COLUMN v.c IS 'of v';
                   CREATE TABLE w (a INTEGER); COMMENT ON TABLE w IS '';";
        db.connection().unwrap().execute_batch(sql).unwrap();
        let served = DuckDbProvider::open(db, None).await.unwrap();
        assert_eq!(served.set_grants(n6k_fusion_testing::memory::everything()).await.unwrap(), []);
        let tables = served.tables();
        let of = |table: &str| tables.iter().find(|listed| listed.name == table).unwrap();
        let on = |column: &str, comment: &str| [(column.to_owned(), comment.to_owned())].into();
        assert_eq!((of("t").comment.as_deref(), &of("t").column_comments), (Some("a table"), &on("b", "of t")));
        assert_eq!((of("v").comment.as_deref(), &of("v").column_comments), (Some("a view"), &on("c", "of v")));
        assert_eq!((of("w").comment.as_deref(), &of("w").column_comments), (None, &[].into()));
    });
}

#[test]
fn lockdown_takes_files_and_settings_away() {
    for on_disk in [true, false] {
        locked_down(on_disk);
    }
}

fn locked_down(on_disk: bool) {
    let directory = tempfile::tempdir().unwrap();
    let outside = directory.path().join("outside.csv");
    std::fs::write(&outside, "a\n1\n").unwrap();
    let sql = directory.path().join("boot.sql");
    std::fs::write(&sql, format!("CREATE TABLE booted AS SELECT * FROM read_csv('{}');", outside.display())).unwrap();
    let path = directory.path().join("held.duckdb");
    let settings = Settings { path: on_disk.then_some(path), sql: Some(sql), lockdown: true, ..Default::default() };
    let db = DuckDb::open(&settings).unwrap();
    let connection = db.connection().unwrap();

    for refused in [
        format!("SELECT * FROM read_csv('{}')", outside.display()),
        format!("ATTACH '{}' AS other", directory.path().join("other.duckdb").display()),
        format!("COPY booted TO '{}'", directory.path().join("out.csv").display()),
        "SET enable_external_access = true".to_owned(),
        "INSTALL httpfs".to_owned(),
    ] {
        assert!(connection.execute_batch(&refused).is_err(), "{refused} (on disk: {on_disk})");
    }
    connection.execute_batch("INSERT INTO booted VALUES (2); CHECKPOINT;").unwrap();
    let count: i64 = connection.query_row("SELECT count(*) FROM booted", [], |r| r.get(0)).unwrap();
    assert_eq!(count, 2);
}

/// `id + 9223372036854775800` overflows on the one row of an id above 7, which the grant hides.
#[test]
fn arithmetic_does_not_fail_on_a_hidden_row() {
    n6k_fusion_testing::run(async {
        let held = [row(1, "a", 1.0, "x"), row(2, "b", 2.0, "x"), row(9, "hidden", 9.0, "x")];
        let made = <InDuckDb as Provider>::make(&held).await;
        // Postgres would run what it reckons cheapest first: this costs more.
        let visible = format!("{}cat{} = 'x' AND id < 5", "lower(upper(".repeat(20), "))".repeat(20));
        let grants = vec![GrantSpec::new("main", "items", "select", Some(&visible))];
        assert_eq!(made.served.set_grants(grants).await.unwrap(), []);
        let mut functions = Functions::default();
        let added = functions.call("add", "i64", &[field(0), literal("i64", "9223372036854775800")]);
        let positive = functions.call("gt", "bool", &[added, literal("i64", "0")]);
        let read_plan = plan(filter(table(&["main", "items"]), positive), WIDTH, &functions);
        let ids: Vec<i64> = read(&*made.served, read_plan).await.unwrap().iter().map(|row| row.0).collect();
        assert_eq!(ids, [1, 2]);
    });
}

/// Asked of the provider alone: what it does not run is run by no one.
#[test]
fn its_own_functions_run_in_it() {
    n6k_fusion_testing::run(async {
        let held = [row(1, "2024-01-30", 4.0, "x"), row(2, "2024-02-10", 9.0, "y"), row(3, "2024-02-20", 16.0, "y")];
        let made = <InDuckDb as Provider>::make(&held).await;
        assert_eq!(made.served.set_grants(vec![GrantSpec::everything("select", None)]).await.unwrap(), []);
        let mut functions = Functions::default();
        let month = functions.call("date_trunc", "date", &[literal("string", "month"), cast(field(1), "date")]);
        let month = cast(month, "string");
        let is_february = functions.call("equal", "bool", &[month.clone(), literal("string", "2024-02-01")]);
        let odd = functions.call("modulus", "i64", &[field(0), literal("i64", "2")]);
        let root = functions.call("sqrt", "fp64", &[field(2)]);
        let joined = functions.call("str_concat", "string", &[field(3), field(3)]);
        let of = select(filter(table(&["main", "items"]), is_february), WIDTH, &[odd, month, root, joined]);
        let found = read(&*made.served, plan(of, WIDTH, &functions)).await.unwrap();
        assert_eq!(found, [row(0, "2024-02-01", 3.0, "yy"), row(1, "2024-02-01", 4.0, "yy")]);
    });
}

#[test]
fn unsafe_functions_do_not_run_in_it() {
    n6k_fusion_testing::run(async {
        let made = <InDuckDb as Provider>::make(&[row(1, "HOME", 1.0, "x")]).await;
        let grants = VERBS.map(|verb| GrantSpec::everything(verb, None)).to_vec();
        assert_eq!(made.served.set_grants(grants).await.unwrap(), []);
        for name in [
            "getenv",
            "getvariable",
            "current_setting",
            "nextval",
            "setval",
            "write_log",
            "sleep_ms",
            "json_serialize_sql",
            "json_serialize_plan",
        ] {
            let mut functions = Functions::default();
            let called = functions.call(name, "string", &[field(1)]);
            let refused = plan(select(table(&["main", "items"]), WIDTH, &[called]), 1, &functions);
            let error = read(&*made.served, refused).await.unwrap_err();
            assert!(error.message.contains(name), "{name}: {error}");
            assert_eq!(error.kind, ErrorKind::NotImplemented, "{name}: {error}");
        }
    });
}

/// `chr` fails on a number below 0, which the grant hides.
#[test]
fn a_function_of_its_own_does_not_fail_on_a_hidden_row() {
    n6k_fusion_testing::run(async {
        let made = <InDuckDb as Provider>::make(&[row(1, "a", 4.0, "x"), row(-1, "hidden", 1.0, "y")]).await;
        let mut functions = Functions::default();
        let letter = functions.call("chr", "string", &[cast(field(0), "i32")]);
        let is_other = functions.call("not_equal", "bool", &[letter, literal("string", "a")]);
        let others = plan(filter(table(&["main", "items"]), is_other), WIDTH, &functions);
        for (visible, fails) in [(None, true), (Some("cat = 'x'"), false)] {
            let grants = vec![GrantSpec::new("main", "items", "select", visible)];
            assert_eq!(made.served.set_grants(grants).await.unwrap(), []);
            assert_eq!(read(&*made.served, others.clone()).await.is_err(), fails, "{visible:?}");
        }
    });
}
