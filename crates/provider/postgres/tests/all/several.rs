//! What one transaction may write (docs/objective.md). Two Postgres databases: `two_phase.rs`.

use std::sync::Arc;

use futures::FutureExt;
use n6k_fusion_protocol::provider::Provider;
use n6k_fusion_scan::Scanned;
use n6k_fusion_testing::client::{Client, Link};
use n6k_fusion_testing::contract::Provider as _;
use n6k_fusion_testing::memory::{Memory, Row, batch, everything, row};
use n6k_fusion_testing::plans::{self, captured};
use n6k_fusion_testing::{run, serving};

use crate::upstream::InPostgres;

fn held() -> Vec<Row> {
    vec![row(2, "b", 2.0, "y"), row(4, "d", 10.0, "y")]
}

/// `db` and `other` have no transactions; `pg` does.
struct Three {
    postgres: InPostgres,
    db: Arc<Memory>,
    other: Arc<Memory>,
    client: Client,
}

impl Three {
    async fn start() -> Self {
        let postgres = InPostgres::make(&held()).await;
        let [db, other] = [(); 2].map(|()| Arc::new(Memory::new(&held())));
        let all: [(&str, Arc<dyn Provider>); 3] =
            [("db", held_in(&db)), ("other", held_in(&other)), ("pg", postgres.provider())];
        let client = Client::new(&serving(all), &["db", "other", "pg"]).await;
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

/// `memory`, all of it granted.
fn held_in(memory: &Arc<Memory>) -> Arc<dyn Provider> {
    let provider = Scanned::new(Arc::clone(memory) as _);
    assert_eq!(provider.set_grants(everything()).now_or_never().unwrap().unwrap(), []);
    Arc::new(provider)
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
];

async fn refused(on_one_link: bool) {
    for (first, second, why) in REFUSED {
        let mut three = Three::start().await;
        let link = three.client.link(1, Some("a"));
        let then = if on_one_link { link } else { three.client.link(2, Some("a")) };
        three.run(link, *first).await.unwrap();
        let error = three.run(then, *second).await.unwrap_err();
        assert!(error.contains(why), "{first:?} {second:?}: {error}");
        if !on_one_link {
            three.client.end(link, "COMMIT").await.unwrap_err();
        }
        three.assert_nothing_saved().await;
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
            let mut three = Three::start().await;
            let link = three.client.link(1, Some("a"));
            for step in steps {
                three.run(link, *step).await.unwrap_or_else(|e| panic!("{steps:?}, {step:?}: {e}"));
            }
            three.client.end(link, "COMMIT").await.unwrap();
            let saved = (three.db.stored().len(), three.postgres.stored().await.len());
            assert_eq!(saved, if steps.contains(&("insert", "pg")) { (2, 3) } else { (3, 2) }, "{steps:?}");
        }
    });
}

#[test]
fn transactions_do_not_count_together() {
    run(async {
        let mut three = Three::start().await;
        let (a, b) = (three.client.link(1, Some("a")), three.client.link(1, Some("b")));
        three.run(a, ("insert", "db")).await.unwrap();
        three.run(b, ("insert", "other")).await.unwrap();
        three.client.end(a, "COMMIT").await.unwrap();
        three.client.end(b, "COMMIT").await.unwrap();
        assert_eq!((three.db.stored().len(), three.other.stored().len()), (3, 3));
    });
}

/// A deferred constraint is checked only at COMMIT.
#[test]
fn commit_that_postgres_refuses() {
    run(async {
        let mut three = Three::start().await;
        let unique = "ALTER TABLE main.items ADD CONSTRAINT one_name UNIQUE (name) DEFERRABLE INITIALLY DEFERRED;
                      INSERT INTO main.items VALUES (5, 'n')";
        three.postgres.admin.batch_execute(unique).await.unwrap();
        let link = three.client.link(3, Some("a"));
        three.run(link, ("insert", "pg")).await.unwrap();
        let error = three.client.end(link, "COMMIT").await.unwrap_err();
        assert!(error.contains("Constraint") && error.contains("one_name"), "{error}");
        three.postgres.settles().await;
        assert_eq!(three.postgres.stored().await.len(), 3);
    });
}
