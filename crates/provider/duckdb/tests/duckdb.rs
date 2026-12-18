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
