use std::sync::Arc;

use n6k_fusion_common::grants::VERBS;
use n6k_fusion_protocol::provider::{self, ErrorKind, GrantSpec, Provider as _};
use n6k_fusion_provider_duckdb::{DuckDb, DuckDbProvider, Settings};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Row, SECRET, row};
use n6k_fusion_testing::plans::{Functions, WIDTH, field, filter, literal, table};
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
