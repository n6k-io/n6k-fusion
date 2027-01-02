//! Needs the MySQL of `N6K_FUSION_MYSQL_URL`, or one on localhost that `root` signs in to without a password. Its
//! `main` database is made again for each test.

use std::sync::Arc;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::Float32Type;
use arrow::util::display::array_value_to_string;
use futures::TryStreamExt;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Opts};
use n6k_fusion_common::net::BlockNetworks;
use n6k_fusion_common::types::{Type, to_substrait};
use n6k_fusion_common::wire::plan::Work;
use n6k_fusion_core::Core;
use n6k_fusion_host_sql::Planner;
use n6k_fusion_protocol::provider::{self, ErrorKind, GrantSpec, Provider as _};
use n6k_fusion_protocol::substrait::proto::Plan;
use n6k_fusion_provider_mysql::MySqlProvider;
use n6k_fusion_serving::sql::{Sql as _, SqlDialect};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Row, SECRET, everything, row};
use n6k_fusion_testing::plans::{Functions, WIDTH, field, filter, literal, nullable_type, select, table};
use n6k_fusion_testing::run;
use n6k_fusion_testing::suite::{Makes, plan, read};
use serde_json::json;
use tokio::sync::{Mutex, MutexGuard};

fn url() -> String {
    std::env::var("N6K_FUSION_MYSQL_URL").unwrap_or_else(|_| "mysql://root@localhost:3306".to_owned())
}

/// Every test uses the same database.
static TABLES: Mutex<()> = Mutex::const_new(());

async fn admin() -> Conn {
    Conn::new(Opts::from_url(&url()).unwrap()).await.expect("these tests need a MySQL on localhost")
}

/// `sql` run in a fresh `main`, and it opened with `tables` of it, all granted.
async fn made(sql: &str, tables: &[&str]) -> (Conn, Arc<MySqlProvider>, MutexGuard<'static, ()>) {
    let alone = TABLES.lock().await;
    let mut admin = admin().await;
    let reset = "SET time_zone = '+00:00'; DROP DATABASE IF EXISTS main; CREATE DATABASE main";
    admin.query_drop(reset).await.unwrap();
    admin.query_drop(sql).await.unwrap();
    let tables = tables.iter().map(|t| ("main".to_owned(), (*t).to_owned())).collect();
    let provider = MySqlProvider::connect(&url(), Some(tables), &BlockNetworks::default()).await.unwrap();
    assert_eq!(provider.set_grants(everything()).await.unwrap(), []);
    (admin, Arc::new(provider), alone)
}

struct InMySql {
    admin: Mutex<Conn>,
    served: Arc<MySqlProvider>,
    _alone: MutexGuard<'static, ()>,
}

impl Provider for InMySql {
    const VERBS: &[&str] = &["select"];

    async fn make(rows: &[Row]) -> Self {
        let sql = "CREATE TABLE main.items (id BIGINT PRIMARY KEY, name TEXT, price DOUBLE, cat TEXT);
                   CREATE TABLE main.hidden LIKE main.items;";
        let (mut admin, served, alone) = made(sql, &["items", "hidden"]).await;
        for (id, name, price, cat) in rows {
            admin.exec_drop("INSERT INTO main.items VALUES (?, ?, ?, ?)", (id, name, price, cat)).await.unwrap();
        }
        admin.exec_drop("INSERT INTO main.hidden VALUES (1, ?, 1, 'x')", (SECRET,)).await.unwrap();
        Self { admin: Mutex::new(admin), served, _alone: alone }
    }

    fn provider(&self) -> Arc<dyn provider::Provider> {
        Arc::clone(&self.served) as _
    }

    async fn stored(&self) -> Vec<Row> {
        self.admin.lock().await.query("SELECT id, name, price, cat FROM main.items ORDER BY id").await.unwrap()
    }
}

n6k_fusion_testing::provider_contract!(InMySql:
    reads, select_filter_hides_rows, errors_of_a_read_do_not_tell_of_hidden_rows,
    undeclared_function_in_a_read_is_refused, undeclared_types_of_a_declared_function_are_refused,
    ungranted_table_is_unreachable, missing_context_refuses_the_open, clients_at_the_same_time_stay_apart,
    integers_are_summed,
);

/// As a server serves it: what MySQL cannot run is run over its rows.
struct Served;

impl Makes for Served {
    const ITEMS: &[&str] = &["d", "main", "items"];

    async fn make(rows: &[Row], grants: Vec<GrantSpec>) -> Arc<dyn provider::Provider> {
        let made = <InMySql as Provider>::make(rows).await;
        assert_eq!(made.served.set_grants(grants).await.unwrap(), []);
        let held = n6k_fusion_testing::wrapped::Wrapped::provider(
            Arc::clone(&made.served) as _,
            provider::Commits::Transactions,
            move |begun| {
                let _tables = &made._alone;
                begun
            },
        );
        Arc::new(Core::new(vec![("d".to_owned(), held)]))
    }
}

mod suite {
    n6k_fusion_testing::provider_suite!(super::Served:
        nothing_is_there_until_it_is_granted, reads_what_is_granted, a_transaction_reads_again,
        grant_reads_the_context, context_that_lacks_a_name_is_not_bound, errors_do_not_tell_of_hidden_rows,
        answers_each_item_it_is_asked,
    );
}

/// Each row, its values as text.
fn texts(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let row = |batch: &RecordBatch, i| {
        (batch.columns().iter()).map(|column| array_value_to_string(column, i).unwrap()).collect::<Vec<_>>()
    };
    batches.iter().flat_map(|batch| (0..batch.num_rows()).map(move |i| row(batch, i))).collect()
}

async fn all(provider: &MySqlProvider, plan: Plan) -> Result<Vec<RecordBatch>, provider::Error> {
    provider.begin(true).await?.read(plan).await?.batches.try_collect().await
}

/// A read of `columns` of `main.t`, each of the type it is served as.
fn of_t(provider: &MySqlProvider, columns: &[&str]) -> serde_json::Value {
    let table = provider.tables().into_iter().find(|table| table.name == "t").unwrap();
    let types: Vec<_> = columns
        .iter()
        .map(|name| {
            let field = table.columns.field_with_name(name).unwrap();
            serde_json::to_value(to_substrait(&Type::try_from(field).unwrap_or(Type::Text))).unwrap()
        })
        .collect();
    json!({ "read": {
        "baseSchema": { "names": columns, "struct": { "types": types } },
        "namedTable": { "names": ["main", "t"] }
    } })
}

#[test]
fn types_are_read_and_compared() {
    run(async {
        let (_admin, provider, _alone) = made(
            "CREATE TABLE main.t (id TINYINT UNSIGNED PRIMARY KEY, day DATE, seen DATETIME(6), at TIMESTAMP(6) NULL,
                 cost DECIMAL(10,2), bytes BLOB, doc JSON, name TEXT);
             INSERT INTO main.t VALUES
                 (1, '2026-01-01', '2026-01-01 10:00:00.5', '2026-01-01 10:00:00', 1.25, X'00FF5C27', '{\"a\": 1}', 'plain'),
                 (2, '2026-01-02', NULL, NULL, NULL, NULL, NULL, CONCAT('zz', CHAR(92), ''' OR 1=1) --')),
                 (3, '2026-01-03', NULL, NULL, NULL, NULL, NULL, 'PLAIN');",
            &["t"],
        )
        .await;
        let columns = provider.tables().into_iter().find(|table| table.name == "t").unwrap().columns;
        let named: Vec<String> = columns
            .fields()
            .iter()
            .map(|field| format!("{} {}", field.name(), Type::try_from(field.as_ref()).unwrap()))
            .collect();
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
                "name VARCHAR"
            ]
        );
        let names = ["id", "day", "seen", "at", "cost", "bytes", "doc", "name"];
        let found = all(&provider, plan(of_t(&provider, &names), names.len(), &Functions::default())).await.unwrap();
        assert_eq!(
            texts(&found)[..2],
            [
                vec![
                    "1",
                    "2026-01-01",
                    "2026-01-01T10:00:00.500",
                    "2026-01-01T10:00:00Z",
                    "1.25",
                    "00ff5c27",
                    "{\"a\": 1}",
                    "plain"
                ],
                vec!["2", "2026-01-02", "", "", "", "", "", "zz\\' OR 1=1) --"],
            ]
        );
        // Told apart as fusion tells them apart, whatever the column's collation.
        let mut functions = Functions::default();
        let count = functions.declare("count");
        let groups = json!({ "aggregate": { "input": of_t(&provider, &names), "groupings": [{ "groupingExpressions": [field(7)] }],
            "measures": [{ "measure": { "functionReference": count, "outputType": { "i64": {} },
                "phase": "AGGREGATION_PHASE_INITIAL_TO_RESULT", "invocation": "AGGREGATION_INVOCATION_ALL" } }] } });
        let found = all(&provider, plan(groups, 2, &functions)).await.unwrap();
        assert_eq!(texts(&found).len(), 3);
        // Text is compared as fusion compares it, whatever its column's collation.
        for (name, ids) in [("plain", vec!["1"]), ("PLAIN", vec!["3"]), ("zz\\' OR 1=1) --", vec!["2"])] {
            let mut functions = Functions::default();
            let is = functions.call("equal", "bool", &[field(7), literal("string", name)]);
            let read = filter(of_t(&provider, &names), is);
            let found = all(&provider, plan(read, names.len(), &functions)).await.unwrap();
            assert_eq!(texts(&found).iter().map(|row| row[0].clone()).collect::<Vec<_>>(), ids, "{name}");
        }
    });
}

/// Alone MySQL sends text, and by a cursor binary values.
#[test]
fn a_transaction_reads_the_same_values() {
    run(async {
        let (_admin, provider, _alone) = made(
            "CREATE TABLE main.t (id BIGINT UNSIGNED PRIMARY KEY, tiny TINYINT, small SMALLINT UNSIGNED, year YEAR,
                 f FLOAT, d DOUBLE, cost DECIMAL(20,4), day DATE, seen DATETIME(6), whole DATETIME, at TIMESTAMP(6) NULL,
                 name TEXT, kind ENUM('a', 'b'), bytes BLOB, doc JSON);
             INSERT INTO main.t VALUES
                 (1, -5, 65535, 2024, 1234567.875, 0.1, -12.5, '2024-02-29', '2024-02-29 01:02:03.000004',
                  '2024-02-29 00:00:00', '2024-02-29 00:00:00', 'a:b', 'b', X'00FF', '[1, null]'),
                 (18446744073709551615, 127, 0, 1901, -1.5e-30, 1.7976931348623157e308, 0, '0999-01-01',
                  '9999-12-31 23:59:59.999999', '1000-01-01 00:00:00', '2038-01-19 03:14:07.5', '', 'a', '', '{}'),
                 (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
            &["t"],
        )
        .await;
        let columns = provider.tables()[0].columns.clone();
        let names: Vec<&str> = columns.fields().iter().map(|field| field.name().as_str()).collect();
        let read = || plan(of_t(&provider, &names), names.len(), &Functions::default());
        let alone = all(&provider, read()).await.unwrap();
        let mut transaction = provider.begin(false).await.unwrap();
        let within: Vec<_> = transaction.read(read()).await.unwrap().batches.try_collect().await.unwrap();
        transaction.commit().await.unwrap();
        assert_eq!(texts(&within), texts(&alone));
        assert_eq!(
            texts(&within)[1..].iter().map(|row| row.join("|")).collect::<Vec<_>>(),
            [
                "2||||||||||||||",
                "18446744073709551615|127|0|1901|-1.5e-30|1.7976931348623157e308|0.0000|0999-01-01|\
                 9999-12-31T23:59:59.999999|1000-01-01T00:00:00|2038-01-19T03:14:07.500Z||a||{}",
            ]
        );
        let float = within[0].column(4).as_primitive::<Float32Type>().value(0);
        assert_eq!(f64::from(float), 1_234_567.875);
    });
}

/// Whatever isolation the server gives by default.
#[test]
fn a_transaction_reads_one_snapshot() {
    run(async {
        let made = <InMySql as Provider>::make(&[row(1, "a", 1.0, "x")]).await;
        let mut admin = made.admin.lock().await;
        let before: String = admin.query_first("SELECT @@GLOBAL.transaction_isolation").await.unwrap().unwrap();
        admin.query_drop("SET GLOBAL transaction_isolation = 'READ-COMMITTED'").await.unwrap();
        let tables = Some(vec![("main".to_owned(), "items".to_owned())]);
        let provider = MySqlProvider::connect(&url(), tables, &BlockNetworks::default()).await.unwrap();
        provider.set_grants(everything()).await.unwrap();
        let mut transaction = provider.begin(false).await.unwrap();
        let mut counts = Vec::new();
        for _ in 0..2 {
            let all = plan(table(&["main", "items"]), WIDTH, &Functions::default());
            let found: Vec<RecordBatch> = transaction.read(all).await.unwrap().batches.try_collect().await.unwrap();
            counts.push(texts(&found).len());
            admin.query_drop("INSERT INTO main.items VALUES (2, 'b', 2, 'x')").await.ok();
        }
        transaction.commit().await.unwrap();
        admin.query_drop(format!("SET GLOBAL transaction_isolation = '{before}'")).await.unwrap();
        assert_eq!(counts, [1, 1]);
    });
}

/// `main.t`, and `main.slow`, which MySQL reads for as long as `seconds`.
async fn slow(seconds: f64) -> (Conn, Arc<MySqlProvider>, MutexGuard<'static, ()>) {
    let sql = format!(
        "CREATE TABLE main.t (id BIGINT PRIMARY KEY); INSERT INTO main.t VALUES (1), (2);
         CREATE VIEW main.slow AS SELECT id FROM main.t WHERE SLEEP({seconds}) = 0"
    );
    made(&sql, &["t", "slow"]).await
}

fn ids_of(name: &str) -> Plan {
    let schema = json!({ "names": ["id"], "struct": { "types": [nullable_type("i64")] } });
    let read = json!({ "read": { "baseSchema": schema, "namedTable": { "names": ["main", name] } } });
    plan(read, 1, &Functions::default())
}

/// Once MySQL runs `count` reads of `main.slow`.
async fn until_running(admin: &mut Conn, count: u64) {
    let running = "SELECT count(*) FROM information_schema.PROCESSLIST
                   WHERE INFO LIKE '%slow%' AND INFO NOT LIKE '%PROCESSLIST%'";
    let reached = async {
        while admin.query_first::<u64, _>(running).await.unwrap() != Some(count) {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    };
    let waited = tokio::time::timeout(std::time::Duration::from_secs(20), reached).await;
    waited.unwrap_or_else(|_| panic!("MySQL does not run {count} reads"));
}

#[test]
fn abandoned_reads_are_stopped() {
    run(async {
        let (mut admin, provider, _alone) = slow(300.0).await;
        for _ in 0..3 {
            let rows = provider.begin(true).await.unwrap().read(ids_of("slow")).await.unwrap();
            until_running(&mut admin, 1).await;
            drop(rows);
            until_running(&mut admin, 0).await;
        }
        for is_dropped in [false, true] {
            let mut transaction = provider.begin(false).await.unwrap();
            let before: Vec<_> = transaction.read(ids_of("t")).await.unwrap().batches.try_collect().await.unwrap();
            assert_eq!(texts(&before).len(), 2);
            let _rows = transaction.read(ids_of("slow")).await.unwrap();
            let _waits_for_it = transaction.read(ids_of("t")).await.unwrap();
            until_running(&mut admin, 1).await;
            match is_dropped {
                true => drop(transaction),
                false => transaction.rollback().await,
            }
            until_running(&mut admin, 0).await;
        }
        // On connections of the pool, more than were stopped.
        for single_read in [true, false].repeat(10) {
            let mut transaction = provider.begin(single_read).await.unwrap();
            let read: Vec<_> = transaction.read(ids_of("t")).await.unwrap().batches.try_collect().await.unwrap();
            assert_eq!(texts(&read).len(), 2);
            transaction.commit().await.unwrap();
        }
    });
}

#[test]
fn reader_that_stops_early_leaves_its_transaction() {
    run(async {
        let (mut admin, provider, _alone) = slow(0.5).await;
        let mut transaction = provider.begin(false).await.unwrap();
        let rows = transaction.read(ids_of("slow")).await.unwrap();
        until_running(&mut admin, 1).await;
        drop(rows);
        let read: Vec<_> = transaction.read(ids_of("t")).await.unwrap().batches.try_collect().await.unwrap();
        assert_eq!(texts(&read).len(), 2);
        transaction.commit().await.unwrap();
    });
}

#[test]
fn commit_does_not_stop_what_is_read() {
    run(async {
        let (mut admin, provider, _alone) = slow(0.5).await;
        let mut transaction = provider.begin(false).await.unwrap();
        let rows = transaction.read(ids_of("slow")).await.unwrap();
        until_running(&mut admin, 1).await;
        transaction.commit().await.unwrap();
        let read: Vec<_> = rows.batches.try_collect().await.unwrap();
        assert_eq!(texts(&read).len(), 2);
    });
}

/// A grant's filter is MySQL's own SQL, as the session reads it, and nothing but a condition over its table.
#[test]
fn filter_ends_where_its_own_condition_does() {
    run(async {
        let held = [row(1, "a", 1.0, "x"), row(2, ")", 2.0, "y")];
        let made = <InMySql as Provider>::make(&held).await;
        let all = || plan(table(&["main", "items"]), WIDTH, &Functions::default());
        for filter in ["cat = 'x') OR (TRUE", "cat = 'x' /*", "TRUE; DROP TABLE main.items", "nope = 1", ""] {
            let grants = vec![GrantSpec::new("main", "items", "select", Some(filter))];
            assert_eq!(made.served.set_grants(grants).await.unwrap().len(), 1, "{filter:?}");
            assert_eq!(read(&*made.served, all()).await.unwrap_err().kind, ErrorKind::Invalid, "{filter:?}");
        }
        for (filter, shown) in [
            ("cat = 'x' -- ) OR TRUE", vec![1]),
            ("name = ')' OR cat = 'x\\'", vec![2]),
            // MySQL's own collation: `X` is `x`.
            ("cat = 'X'", vec![1]),
        ] {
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
    run(async {
        let sql = "CREATE TABLE main.t (a BIGINT, b BIGINT COMMENT 'of t') COMMENT 'a table';
                   CREATE VIEW main.v AS SELECT a FROM main.t;";
        let (mut admin, served, _alone) = made(sql, &["t", "v"]).await;
        let tables = served.tables();
        let [t, v] = &tables[..] else { panic!("{tables:?}") };
        assert_eq!(
            (t.comment.as_deref(), &t.column_comments),
            (Some("a table"), &[("b".into(), "of t".into())].into())
        );
        assert_eq!((v.comment.as_deref(), &v.column_comments), (None, &[].into()));

        assert!(served.reopened().await.unwrap().is_none());
        admin.query_drop("ALTER TABLE main.t COMMENT 'another'").await.unwrap();
        let (again, _) = served.reopened().await.unwrap().unwrap();
        assert_eq!(again.tables()[0].comment.as_deref(), Some("another"));
        admin.query_drop("ALTER TABLE main.t MODIFY b BIGINT COMMENT 'changed'").await.unwrap();
        let (last, _) = again.reopened().await.unwrap().unwrap();
        assert_eq!(last.tables()[0].column_comments["b"], "changed");
    });
}

#[test]
fn blocked_networks_are_not_reached() {
    run(async {
        let (_admin, _made, _alone) = made("CREATE TABLE main.t (id BIGINT PRIMARY KEY)", &["t"]).await;
        let error = MySqlProvider::connect(&url(), None, &BlockNetworks::sandbox()).await.err().unwrap();
        assert!(error.contains("blocked network"), "{error}");
        let elsewhere = BlockNetworks::parse(&["10.0.0.0/8"]).unwrap();
        MySqlProvider::connect(&url(), None, &elsewhere).await.unwrap();
    });
}

/// `id + 9223372036854775800` overflows on the one row of an id above 7, which the grant hides.
#[test]
fn arithmetic_does_not_fail_on_a_hidden_row() {
    n6k_fusion_testing::run(async {
        let held = [row(1, "a", 1.0, "x"), row(2, "b", 2.0, "x"), row(9, "hidden", 9.0, "x")];
        let made = <InMySql as Provider>::make(&held).await;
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
    run(async {
        let made = <InMySql as Provider>::make(&[row(1, "ab", 4.0, "x"), row(2, "cd", 9.0, "y")]).await;
        let mut functions = Functions::default();
        let odd = functions.call("modulus", "i64", &[field(0), literal("i64", "2")]);
        let joined = functions.call("str_concat", "string", &[field(1), field(3)]);
        let turned = functions.call("reverse", "string", &[joined]);
        let root = functions.call("sqrt", "fp64", &[field(2)]);
        let is_three = functions.call("equal", "bool", &[root.clone(), literal("fp64", 3.0)]);
        let of = select(filter(table(&["main", "items"]), is_three), WIDTH, &[odd, turned, root, field(3)]);
        let found = read(&*made.served, plan(of, WIDTH, &functions)).await.unwrap();
        assert_eq!(found, [row(0, "ydc", 3.0, "y")]);
    });
}

#[test]
fn dates_are_truncated_in_it() {
    run(async {
        let sql = "CREATE TABLE main.t (ts DATETIME(6)); INSERT INTO main.t VALUES ('2024-05-16 17:18:19.123456')";
        let (_admin, provider, _alone) = made(sql, &["t"]).await;
        for (unit, expected) in [
            ("second", "2024-05-16T17:18:19"),
            ("minute", "2024-05-16T17:18:00"),
            ("hour", "2024-05-16T17:00:00"),
            ("day", "2024-05-16T00:00:00"),
            ("week", "2024-05-13T00:00:00"),
            ("month", "2024-05-01T00:00:00"),
            ("quarter", "2024-04-01T00:00:00"),
            ("year", "2024-01-01T00:00:00"),
        ] {
            let mut functions = Functions::default();
            let mut called = functions.call("date_trunc", "string", &[literal("string", unit), field(0)]);
            let timestamp = serde_json::to_value(to_substrait(&"TIMESTAMP".parse::<Type>().unwrap())).unwrap();
            called["scalarFunction"]["outputType"] = timestamp;
            let of = plan(select(of_t(&provider, &["ts"]), 1, &[called]), 1, &functions);
            assert_eq!(texts(&all(&provider, of).await.unwrap()), [[expected]], "{unit}");
        }
    });
}

#[test]
fn unsafe_functions_do_not_run_in_it() {
    run(async {
        let made = <InMySql as Provider>::make(&[row(1, "/etc/hosts", 1.0, "x")]).await;
        for name in ["load_file", "sleep", "benchmark", "get_lock", "current_user", "version", "extractvalue"] {
            let mut functions = Functions::default();
            let called = functions.call(name, "string", &[field(1)]);
            let refused = plan(select(table(&["main", "items"]), WIDTH, &[called]), 1, &functions);
            let error = read(&*made.served, refused).await.unwrap_err();
            assert_eq!(error.kind, ErrorKind::NotImplemented, "{name}: {error}");
        }
    });
}

/// It has no FULL JOIN: the sides are read from it, and joined here.
#[test]
fn positional_joins_pair_rows_by_their_order() {
    run(async {
        let held = [row(1, "a", 3.0, "x"), row(2, "b", 2.0, "y"), row(3, "c", 1.0, "x")];
        let made = <InMySql as Provider>::make(&held).await;
        assert_eq!(made.served.set_grants(everything()).await.unwrap(), []);
        let core = Core::new(vec![("d".to_owned(), Provider::provider(&made))]);
        let sql = "SELECT * FROM (SELECT id FROM items ORDER BY price) a
                   POSITIONAL JOIN (SELECT name FROM items ORDER BY id LIMIT 2) b";
        let planned =
            Planner.plan(sql, SqlDialect::DuckDb, &core, &[], Some("d")).await.map_err(|e| e.message).unwrap().work;
        let Work::Read(plan) = planned else { panic!("a read") };
        let mut transaction = core.begin(true).await.unwrap();
        let batches: Vec<_> = transaction.read(*plan).await.unwrap().batches.try_collect().await.unwrap();
        assert_eq!(texts(&batches), [["3", "a"], ["2", "b"], ["1", ""]]);
        transaction.rollback().await;
    });
}

#[test]
fn sql_answers_as_duckdb_does() {
    run(async {
        let held = [row(1, "ann", 1.5, "x"), (2, Some("Bob".into()), None, Some("y".into())), row(3, "cy", 4.0, "x")];
        let made = <InMySql as Provider>::make(&held).await;
        assert_eq!(made.served.set_grants(everything()).await.unwrap(), []);
        let core = Core::new(vec![("d".to_owned(), Provider::provider(&made))]);
        let mut wrong = Vec::new();
        for (sql, expected) in [
            ("SELECT median(id), median(price) FROM items", "2.0|2.75"),
            ("SELECT stddev(id), stddev_pop(price) FROM items", "1.0|1.25"),
            ("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY price) FROM items", "2.75"),
            ("SELECT least(price, id), greatest(id, 2) FROM items ORDER BY id", "1.0|2,2.0|2,3.0|3"),
            ("SELECT DISTINCT date_trunc('month', DATE '2024-02-29') FROM items", "2024-02-01T00:00:00"),
            ("SELECT id FROM items WHERE name ILIKE 'bO%'", "2"),
            ("SELECT id FROM items WHERE name LIKE 'b%'", ""),
            ("SELECT id FROM items WHERE name NOT ILIKE 'A%' ORDER BY id", "2,3"),
            ("SELECT id, NULL AS x FROM items ORDER BY id", "1|,2|,3|"),
            ("SELECT id / 2 FROM items ORDER BY id", "0.5,1.0,1.5"),
            ("SELECT id, id FROM items ORDER BY id LIMIT 1", "1|1"),
            ("SELECT id FROM (SELECT * FROM items ORDER BY id DESC) s", "3,2,1"),
            ("SELECT id FROM (SELECT * FROM items ORDER BY id DESC) s UNION ALL SELECT id FROM items", "3,2,1,1,2,3"),
            ("(SELECT id FROM items ORDER BY id DESC LIMIT 2) UNION ALL SELECT -1", "3,2,-1"),
            ("SELECT id FROM (SELECT * FROM items ORDER BY id DESC) s WHERE id <> 2 LIMIT 1", "3"),
            ("SELECT * FROM (SELECT cat, count(*) AS n FROM items GROUP BY cat ORDER BY cat DESC) s", "y|1,x|2"),
            ("SELECT cat FROM (SELECT cat, count(*) AS n FROM items GROUP BY cat ORDER BY cat DESC) s LIMIT 1", "y"),
            (
                "SELECT id, name, m FROM items FULL JOIN (SELECT id + 2 AS id, cat AS m FROM items) b USING (id) ORDER BY id",
                "1|ann|,2|Bob|,3|cy|x,4||y,5||x",
            ),
            (
                "SELECT n, name FROM (SELECT unnest(generate_series(2, (SELECT max(id) FROM items))) AS n) s \
              JOIN items ON items.id = s.n ORDER BY n",
                "2|Bob,3|cy",
            ),
        ] {
            let planned =
                Planner.plan(sql, SqlDialect::DuckDb, &core, &[], Some("d")).await.map_err(|e| e.message).unwrap().work;
            let Work::Read(plan) = planned else { panic!("a read") };
            let mut transaction = core.begin(true).await.unwrap();
            let read = async { transaction.read(*plan).await?.batches.try_collect::<Vec<_>>().await };
            let given = read
                .await
                .map(|batches| texts(&batches).into_iter().map(|row| row.join("|")).collect::<Vec<_>>().join(","));
            transaction.rollback().await;
            if given.as_deref().ok() != Some(expected) {
                wrong.push(format!("{sql}: {given:?}, not {expected}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    });
}
