//! What one transaction may write (docs/objective.md).

use std::sync::Arc;

use n6k_fusion_core::database::Database;
use n6k_fusion_testing::client::{Client, Link};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Memory, Row, batch, row};
use n6k_fusion_testing::plans::{self, captured};
use n6k_fusion_testing::{run, serving};

use crate::upstream::{InPostgres, open};

fn held() -> Vec<Row> {
    vec![row(2, "b", 2.0, "y"), row(4, "d", 10.0, "y")]
}

/// `db` and `other` have no transactions; `pg` and `pg2` do.
struct Four {
    postgres: InPostgres,
    db: Arc<Memory>,
    other: Arc<Memory>,
    client: Client,
}

impl Four {
    async fn start() -> Self {
        let postgres = InPostgres::make(&held()).await;
        let pg2 = open(&["items"]).await;
        let [db, other] = [(); 2].map(|()| Arc::new(Memory::new(&held())));
        let all: [(&str, Arc<dyn Database>); 4] =
            [("db", db.clone()), ("other", other.clone()), ("pg", postgres.database()), ("pg2", pg2)];
        let client = Client::new(&serving(all), &["db", "other", "pg", "pg2"]).await;
        Self { postgres, db, other, client }
    }

    async fn run(&mut self, link: Link, (what, on): (&str, &str)) -> Result<(), String> {
        match what {
            "read" => self.client.run(link, &plans::all_of(&[on, "main", "items"])).await.map(drop),
            "insert" => self.client.insert(link, on, &batch(&[row(9, "n", 1.0, "x")])).await,
            _ => self.client.run(link, &captured(what, &[("catalog", on.into())])).await.map(drop),
        }
    }

    async fn assert_nothing_saved(&self) {
        self.postgres.settles().await;
        assert_eq!((self.db.stored(), self.other.stored()), (held(), held()));
        assert_eq!(self.postgres.stored().await, held());
    }
}

type Step = (&'static str, &'static str);

const REFUSED: &[(Step, Step, &str)] = &[
    // A write without transactions, then anything on that database.
    (("insert", "db"), ("insert", "db"), "does not support transactions"),
    (("insert", "db"), ("update", "db"), "does not support transactions"),
    (("delete", "db"), ("read", "db"), "does not support transactions"),
    (("update", "db"), ("read", "db"), "does not support transactions"),
    // One without transactions, and another database's.
    (("insert", "db"), ("insert", "other"), "does not support transactions"),
    (("insert", "db"), ("insert", "pg"), "does not support transactions"),
    (("insert", "pg"), ("insert", "db"), "does not support transactions"),
    (("insert", "pg"), ("delete", "db"), "does not support transactions"),
    // Two that have transactions, but not two-phase commit.
    (("insert", "pg"), ("insert", "pg2"), "two-phase commit"),
];

async fn refused(on_one_link: bool) {
    for (first, second, why) in REFUSED {
        let mut four = Four::start().await;
        let link = four.client.link(1, Some("a"));
        let then = if on_one_link { link } else { four.client.link(2, Some("a")) };
        four.run(link, *first).await.unwrap();
        let error = four.run(then, *second).await.unwrap_err();
        assert!(error.contains(why), "{first:?} {second:?}: {error}");
        if !on_one_link {
            four.client.end(link, "COMMIT").await.unwrap_err();
        }
        four.assert_nothing_saved().await;
    }
}

#[test]
fn refused_on_one_link_and_nothing_is_saved() {
    run(refused(true));
}

#[test]
fn refused_over_two_links_and_nothing_is_saved() {
    run(refused(false));
}

#[test]
fn allowed() {
    let allowed: [&[Step]; 3] = [
        &[("read", "db"), ("insert", "db")],
        &[("read", "pg"), ("insert", "db"), ("read", "pg"), ("read", "other")],
        &[("read", "db"), ("insert", "pg"), ("read", "pg"), ("read", "db")],
    ];
    run(async {
        for steps in allowed {
            let mut four = Four::start().await;
            let link = four.client.link(1, Some("a"));
            for step in steps {
                four.run(link, *step).await.unwrap_or_else(|e| panic!("{steps:?}, {step:?}: {e}"));
            }
            four.client.end(link, "COMMIT").await.unwrap();
            let saved = (four.db.stored().len(), four.postgres.stored().await.len());
            assert_eq!(saved, if steps.contains(&("insert", "pg")) { (2, 3) } else { (3, 2) }, "{steps:?}");
        }
    });
}

#[test]
fn transactions_do_not_count_together() {
    run(async {
        let mut four = Four::start().await;
        let (a, b) = (four.client.link(1, Some("a")), four.client.link(1, Some("b")));
        four.run(a, ("insert", "db")).await.unwrap();
        four.run(b, ("insert", "other")).await.unwrap();
        four.client.end(a, "COMMIT").await.unwrap();
        four.client.end(b, "COMMIT").await.unwrap();
        assert_eq!((four.db.stored().len(), four.other.stored().len()), (3, 3));
    });
}

/// A deferred constraint is checked only at COMMIT.
#[test]
fn commit_that_postgres_refuses() {
    run(async {
        let mut four = Four::start().await;
        let unique = "ALTER TABLE main.items ADD CONSTRAINT one_name UNIQUE (name) DEFERRABLE INITIALLY DEFERRED;
                      INSERT INTO main.items VALUES (5, 'n')";
        four.postgres.admin.batch_execute(unique).await.unwrap();
        let link = four.client.link(3, Some("a"));
        four.run(link, ("insert", "pg")).await.unwrap();
        let error = four.client.end(link, "COMMIT").await.unwrap_err();
        assert!(error.contains("Constraint") && error.contains("one_name"), "{error}");
        four.postgres.settles().await;
        assert_eq!(four.postgres.stored().await.len(), 3);
    });
}

// Two with two-phase commit

const OTHERS: &str = "CREATE TABLE main.others (id bigint UNIQUE DEFERRABLE INITIALLY DEFERRED, name text,
                          price double precision, cat text);
                      ALTER TABLE main.items DROP CONSTRAINT items_pkey, ADD UNIQUE (id) DEFERRABLE INITIALLY DEFERRED";

/// Inserts 9 into `pg`'s items and `pg2`'s others, and commits.
async fn write_both(taken_in: Option<&str>) -> (Result<(), String>, [i64; 2], InPostgres) {
    let postgres = InPostgres::make(&[]).await;
    let on: String = postgres.admin.query_one("SHOW max_prepared_transactions", &[]).await.unwrap().get(0);
    assert_ne!(on, "0", "Postgres has two-phase commit off: set max_prepared_transactions and restart it");
    postgres.admin.batch_execute(OTHERS).await.unwrap();
    if let Some(table) = taken_in {
        postgres.admin.batch_execute(&format!("INSERT INTO main.{table} VALUES (9)")).await.unwrap();
    }
    let served = serving([("pg", postgres.database()), ("pg2", open(&["others"]).await as Arc<dyn Database>)]);
    let mut client = Client::new(&served, &["pg", "pg2"]).await;
    let link = client.link(1, None);
    let rows = n6k_fusion_testing::client::ipc(&batch(&[row(9, "n", 1.0, "x")]));
    let outcome = async {
        for (catalog, table) in [("pg", "items"), ("pg2", "others")] {
            let plan = captured("insert", &[("catalog", catalog.into()), ("table", table.into())]);
            client.insert_with(link, &plan, &rows);
            client.reply(link).await?;
        }
        client.end(link, "COMMIT").await
    }
    .await;
    postgres.settles().await;
    let counts = [
        postgres.count("SELECT count(*) FROM main.items").await,
        postgres.count("SELECT count(*) FROM main.others").await,
    ];
    (outcome, counts, postgres)
}

#[test]
fn two_with_two_phase_commit_are_both_saved() {
    let (outcome, counts, _) = run(write_both(None));
    assert_eq!((outcome, counts), (Ok(()), [1, 1]));
}

#[test]
fn two_with_two_phase_commit_fail_together() {
    run(async {
        for (taken_in, before) in [("items", [1, 0]), ("others", [0, 1])] {
            let (outcome, counts, postgres) = write_both(Some(taken_in)).await;
            outcome.unwrap_err();
            assert_eq!(counts, before, "{taken_in}");
            assert_eq!(postgres.count("SELECT count(*) FROM pg_prepared_xacts").await, 0);
        }
    });
}
