//! Needs the MySQL of `N6K_FUSION_MYSQL_URL`, or one on localhost that `root` signs in to without a password.

use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::{JoinType, TableReference};
use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder, LogicalTableSource, col, lit};
use futures::TryStreamExt;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Opts};
use n6k_fusion_core::database::Database;
use n6k_fusion_core::net::BlockNetworks;
use n6k_fusion_core::types::Type;
use n6k_fusion_core::write::{Output, Plan};
use n6k_fusion_provider_mysql::MySqlDatabase;
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Row, SECRET};
use n6k_fusion_testing::run;
use tokio::sync::{Mutex, MutexGuard};

fn url() -> String {
    std::env::var("N6K_FUSION_MYSQL_URL").unwrap_or_else(|_| "mysql://root@localhost:3306".to_owned())
}

/// Every test uses the same database.
static TABLES: Mutex<()> = Mutex::const_new(());

async fn admin() -> Conn {
    Conn::new(Opts::from_url(&url()).unwrap()).await.expect("these tests need a MySQL on localhost")
}

/// `sql` run in a fresh `main`, and it opened with `tables` of it.
async fn made(sql: &str, tables: &[&str]) -> (Conn, MySqlDatabase, MutexGuard<'static, ()>) {
    let alone = TABLES.lock().await;
    let mut admin = admin().await;
    let reset = "SET time_zone = '+00:00'; DROP DATABASE IF EXISTS main; CREATE DATABASE main";
    admin.query_drop(reset).await.unwrap();
    admin.query_drop(sql).await.unwrap();
    let tables = tables.iter().map(|t| ("main".to_owned(), (*t).to_owned())).collect();
    (admin, MySqlDatabase::connect(&url(), Some(tables), &BlockNetworks::default()).await.unwrap(), alone)
}

struct InMySql {
    admin: tokio::sync::Mutex<Conn>,
    served: Arc<MySqlDatabase>,
    _alone: MutexGuard<'static, ()>,
}

impl Provider for InMySql {
    async fn make(rows: &[Row]) -> Self {
        let sql = "CREATE TABLE main.items (id BIGINT PRIMARY KEY, name TEXT, price DOUBLE, cat TEXT);
                   CREATE TABLE main.hidden LIKE main.items;";
        let (mut admin, served, alone) = made(sql, &["items", "hidden"]).await;
        for (id, name, price, cat) in rows {
            admin.exec_drop("INSERT INTO main.items VALUES (?, ?, ?, ?)", (id, name, price, cat)).await.unwrap();
        }
        admin.exec_drop("INSERT INTO main.hidden VALUES (1, ?, 1, 'x')", (SECRET,)).await.unwrap();
        Self { admin: tokio::sync::Mutex::new(admin), served: Arc::new(served), _alone: alone }
    }

    fn database(&self) -> Arc<dyn Database> {
        Arc::clone(&self.served) as _
    }

    async fn stored(&self) -> Vec<Row> {
        self.admin.lock().await.query("SELECT id, name, price, cat FROM main.items ORDER BY id").await.unwrap()
    }
}

n6k_fusion_testing::provider_contract!(InMySql:
    reads, select_filter_hides_rows, errors_of_a_read_do_not_tell_of_hidden_rows,
    undeclared_function_in_a_read_is_refused, ungranted_table_is_unreachable,
);

fn scan(database: &dyn Database, table: &str) -> LogicalPlanBuilder {
    let source = Arc::new(LogicalTableSource::new(database.table("main", table).unwrap().readable()));
    LogicalPlanBuilder::scan(TableReference::partial("main", table), source, None).unwrap()
}

async fn read(database: &dyn Database, plan: LogicalPlan) -> Vec<RecordBatch> {
    let transaction = database.begin(true).await.unwrap();
    let Output::Rows(rows) = database.execute(transaction, Plan::Read(plan)).await.unwrap() else { panic!("no rows") };
    rows.try_collect().await.unwrap()
}

/// Each row, its values as text.
fn texts(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let row = |batch: &RecordBatch, i| {
        (batch.columns().iter()).map(|column| array_value_to_string(column, i).unwrap()).collect::<Vec<_>>()
    };
    batches.iter().flat_map(|batch| (0..batch.num_rows()).map(move |i| row(batch, i))).collect()
}

#[test]
fn types_are_read_and_compared() {
    run(async {
        let (_admin, database, _alone) = made(
            "CREATE TABLE main.t (id TINYINT UNSIGNED PRIMARY KEY, day DATE, seen DATETIME(6), at TIMESTAMP(6) NULL,
                 cost DECIMAL(10,2), bytes BLOB, doc JSON, noon TIME, name TEXT);
             INSERT INTO main.t VALUES
                 (1, '2026-01-01', '2026-01-01 10:00:00.5', '2026-01-01 10:00:00', 1.25, X'00FF5C27', '{\"a\": 1}', '12:00', 'plain'),
                 (2, '2026-01-02', NULL, NULL, NULL, NULL, NULL, NULL, CONCAT('zz', CHAR(92), ''' OR 1=1) --'));",
            &["t"],
        )
        .await;
        let columns = database.table("main", "t").unwrap().columns;
        let named: Vec<String> = columns.iter().map(|c| format!("{} {}", c.name, c.data_type)).collect();
        assert_eq!(
            named,
            [
                "id UTINYINT",
                "day DATE",
                "seen TIMESTAMP",
                "at TIMESTAMP WITH TIME ZONE",
                "cost DECIMAL(10,2)",
                "bytes BLOB",
                "doc JSON",
                "noon VARCHAR",
                "name VARCHAR"
            ]
        );
        let all = read(&database, scan(&database, "t").build().unwrap()).await;
        assert_eq!(
            texts(&all),
            [
                vec![
                    "1",
                    "2026-01-01",
                    "2026-01-01T10:00:00.500",
                    "2026-01-01T10:00:00Z",
                    "1.25",
                    "00ff5c27",
                    "{\"a\": 1}",
                    "",
                    "plain"
                ],
                vec!["2", "2026-01-02", "", "", "", "", "", "", "zz\\' OR 1=1) --"],
            ]
        );
        let day = Type::Date.literal(
            datafusion::common::ScalarValue::try_from_array(&Type::Date.read_constant("2026-01-02").unwrap(), 0)
                .unwrap(),
        );
        let plan = scan(&database, "t")
            .filter(col("day").eq(day).or(col("cost").gt(lit(1))))
            .unwrap()
            .sort(vec![col("seen").sort(true, true)])
            .unwrap()
            .limit(1, None)
            .unwrap()
            .project([col("id")])
            .unwrap();
        assert!(database.can_run(&plan.clone().build().unwrap()));
        assert_eq!(texts(&read(&database, plan.build().unwrap()).await), [vec!["1"]]);
        let awkward = scan(&database, "t").filter(col("name").eq(lit("zz\\' OR 1=1) --"))).unwrap();
        let awkward = awkward.project([col("id")]).unwrap().build().unwrap();
        assert_eq!(texts(&read(&database, awkward).await), [vec!["2"]]);
    });
}

#[test]
fn a_full_join_is_left_to_the_server() {
    run(async {
        let (_admin, database, _alone) = made("CREATE TABLE main.t (id BIGINT PRIMARY KEY)", &["t"]).await;
        let join = |kind| {
            let right = scan(&database, "t").alias("r").unwrap().build().unwrap();
            scan(&database, "t").join(right, kind, (vec!["id"], vec!["id"]), None).unwrap().build().unwrap()
        };
        assert!(database.can_run(&join(JoinType::Left)));
        assert!(!database.can_run(&join(JoinType::Full)));
    });
}

#[test]
fn blocked_networks_are_not_reached() {
    run(async {
        let (_admin, _made, _alone) = made("CREATE TABLE main.t (id BIGINT PRIMARY KEY)", &["t"]).await;
        let error = MySqlDatabase::connect(&url(), None, &BlockNetworks::sandbox()).await.err().unwrap();
        assert!(error.contains("blocked network"), "{error}");
        let elsewhere = BlockNetworks::parse(&["10.0.0.0/8"]).unwrap();
        MySqlDatabase::connect(&url(), None, &elsewhere).await.unwrap();
    });
}
