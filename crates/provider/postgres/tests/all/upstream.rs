use std::collections::HashMap;
use std::sync::Arc;

use n6k_fusion_common::grants::VERBS;
use n6k_fusion_common::net::BlockNetworks;
use n6k_fusion_protocol::provider::{self, Commits, GrantSpec, Provider as _, Table};
use n6k_fusion_provider_postgres::PostgresProvider;
use n6k_fusion_testing::Waiting;
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Row, SECRET, everything};
use n6k_fusion_testing::suite::Makes;
use n6k_fusion_testing::wrapped::Wrapped;
use tokio::sync::{Mutex, MutexGuard};
use tokio_postgres::{Client, NoTls};

/// Not the Python tests' database: both may run at once.
pub const DATABASE: &str = "n6k_fusion_rust";

/// Every test uses the same tables.
static TABLES: Mutex<()> = Mutex::const_new(());

const PORT: u16 = 5432;

pub async fn connect(database: &str, port: u16) -> Result<Client, tokio_postgres::Error> {
    let user = std::env::var("USER").unwrap();
    let at = format!("host=localhost port={port} user={user} dbname={database}");
    let (client, connection) = tokio_postgres::connect(&at, NoTls).await?;
    tokio::spawn(connection);
    Ok(client)
}

pub struct InPostgres {
    pub admin: Client,
    pub served: Arc<PostgresProvider>,
    _alone: MutexGuard<'static, ()>,
}

/// `tables` of `main`, all of each granted.
pub async fn open(database: &str, port: u16, tables: &[&str]) -> Arc<PostgresProvider> {
    let tables = tables.iter().map(|t| ("main".to_owned(), (*t).to_owned())).collect();
    opened(&std::env::var("USER").unwrap(), database, port, Some(tables)).await
}

pub fn table(provider: &dyn provider::Provider, schema: &str, name: &str) -> Table {
    provider.tables().into_iter().find(|table| (&*table.schema, &*table.name) == (schema, name)).unwrap()
}

/// All that `user` may read.
pub async fn open_all(user: &str) -> Arc<PostgresProvider> {
    opened(user, DATABASE, PORT, None).await
}

pub async fn try_open(user: &str, tables: Option<&[&str]>) -> Result<PostgresProvider, String> {
    let tables = tables.map(|tables| tables.iter().map(|t| ("main".to_owned(), (*t).to_owned())).collect());
    PostgresProvider::connect(params(user, DATABASE, PORT), tables, &BlockNetworks::default()).await
}

pub async fn try_open_blocking(block: &BlockNetworks) -> Result<PostgresProvider, String> {
    let user = std::env::var("USER").unwrap();
    PostgresProvider::connect(params(&user, DATABASE, PORT), None, block).await
}

async fn opened(user: &str, database: &str, port: u16, tables: Option<Vec<(String, String)>>) -> Arc<PostgresProvider> {
    let anywhere = BlockNetworks::default();
    let opened = PostgresProvider::connect(params(user, database, port), tables, &anywhere).await.unwrap();
    assert_eq!(opened.set_grants(everything()).await.unwrap(), []);
    Arc::new(opened)
}

fn params(user: &str, database: &str, port: u16) -> HashMap<String, String> {
    HashMap::from(
        [("host", "localhost"), ("port", &port.to_string()), ("user", user), ("db", database), ("sslmode", "disable")]
            .map(|(name, value)| (name.to_owned(), value.to_owned())),
    )
}

impl Provider for InPostgres {
    const VERBS: &[&str] = &VERBS;

    async fn make(rows: &[Row]) -> Self {
        let alone = TABLES.lock().await;
        let postgres = connect("postgres", PORT).await.expect("these tests need a Postgres on localhost");
        let exists = postgres.query("SELECT 1 FROM pg_database WHERE datname = $1", &[&DATABASE]).await.unwrap();
        if exists.is_empty() {
            postgres.batch_execute(&format!("CREATE DATABASE {DATABASE}")).await.unwrap();
        }
        let admin = connect(DATABASE, PORT).await.unwrap();
        admin
            .batch_execute(
                "SET client_min_messages = warning;
                 SET lock_timeout = '5s';
                 DROP SCHEMA IF EXISTS main CASCADE;
                 CREATE SCHEMA main;
                 CREATE TABLE main.items (id bigint PRIMARY KEY, name text, price double precision, cat text);
                 CREATE TABLE main.hidden (LIKE main.items);",
            )
            .await
            .unwrap();
        let insert = "INSERT INTO main.items VALUES ($1, $2, $3, $4)";
        for (id, name, price, cat) in rows {
            admin.execute(insert, &[id, name, price, cat]).await.unwrap();
        }
        admin.execute("INSERT INTO main.hidden VALUES (1, $1, 1, 'x')", &[&SECRET]).await.unwrap();
        Self { admin, served: open(DATABASE, PORT, &["items", "hidden"]).await, _alone: alone }
    }

    fn provider(&self) -> Arc<dyn provider::Provider> {
        Arc::clone(&self.served) as _
    }

    async fn stored(&self) -> Vec<Row> {
        let found = self.admin.query("SELECT * FROM main.items ORDER BY id", &[]).await.unwrap();
        found.iter().map(|r| (r.get(0), r.get(1), r.get(2), r.get(3))).collect()
    }
}

impl InPostgres {
    pub async fn count(&self, sql: &str) -> i64 {
        self.admin.query_one(sql, &[]).await.unwrap().get(0)
    }

    pub async fn count_open_transactions(&self) -> i64 {
        // A failed transaction has no xact_start, though it is still open.
        self.count(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()
             AND backend_type = 'client backend' AND (xact_start IS NOT NULL OR state LIKE 'idle in transaction%')",
        )
        .await
    }

    /// Once every transaction has ended.
    pub async fn settles(&self) {
        let waiting = Waiting::begin();
        while self.count_open_transactions().await > 0 {
            waiting.on("a transaction is left open").await;
        }
    }

    /// Once a connection waits for a lock that another has.
    pub async fn is_waited_for(&self) {
        let waits =
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'";
        let waiting = Waiting::begin();
        while self.count(waits).await == 0 {
            waiting.on("nothing waits for a lock").await;
            // Within a transaction it is not looked at again otherwise.
            self.admin.batch_execute("SELECT pg_stat_clear_snapshot()").await.unwrap();
        }
    }
}

/// For `provider_suite!`.
pub struct Made;

impl Makes for Made {
    const ITEMS: &[&str] = &["main", "items"];

    async fn make(rows: &[Row], grants: Vec<GrantSpec>) -> Arc<dyn provider::Provider> {
        let postgres = InPostgres::make(rows).await;
        assert_eq!(postgres.served.set_grants(grants).await.unwrap(), []);
        let (served, held) = (Arc::clone(&postgres.served), Arc::new(postgres));
        Wrapped::provider(served, Commits::Transactions, move |begun| {
            let _tables = &held;
            begun
        })
    }
}
