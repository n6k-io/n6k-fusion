use std::sync::Arc;

use n6k_fusion_core::database::Database;
use n6k_fusion_provider_duckdb::{DuckDb, DuckDbDatabase, Settings};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Row, SECRET};

struct InDuckDb {
    db: Arc<DuckDb>,
    served: Arc<DuckDbDatabase>,
}

impl Provider for InDuckDb {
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
        let served = Arc::new(DuckDbDatabase::open(Arc::clone(&db), None).await.unwrap());
        Self { db, served }
    }

    fn database(&self) -> Arc<dyn Database> {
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
