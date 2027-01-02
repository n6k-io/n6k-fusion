//! A statement's time does not count while it waits for a connection of the pool.

use std::time::Duration;

use n6k_fusion_serving::served::Served;
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::row;
use n6k_fusion_testing::plans::all_of;
use n6k_fusion_testing::{HANGS, run, serving, serving_by};
use tokio::time::{sleep, timeout};

use crate::upstream::InPostgres;

const LIMIT: Duration = Duration::from_millis(500);

/// As many as the pool has connections.
const READS: i64 = 10;

fn plan() -> String {
    format!("PLAN\n1\n1\n0\n{}", all_of(&["pg", "main", "items"]))
}

#[test]
fn waiting_for_the_pool_does_not_count() {
    run(async {
        let postgres = InPostgres::make(&[row(1, "a", 1.0, "x")]).await;
        let others = serving([("pg", postgres.provider())]);
        let limited = Served::default().with_query_time(Some(LIMIT));
        let limited = serving_by(limited, [("pg", postgres.provider())]);
        let (mut many, mut one) = (Client::new(&others, &["pg"]).await, Client::new(&limited, &["pg"]).await);

        postgres.admin.batch_execute("BEGIN; LOCK TABLE main.items IN ACCESS EXCLUSIVE MODE").await.unwrap();
        for _ in 0..READS {
            let link = many.link(1, None);
            many.control(link, &plan());
        }
        let blocked = async {
            let waiting = "SELECT count(*) FROM pg_locks WHERE relation = 'main.items'::regclass AND NOT granted";
            while postgres.count(waiting).await < READS {
                sleep(Duration::from_millis(10)).await;
            }
        };
        timeout(HANGS, blocked).await.expect("the pool has connections left");
        let waits = one.link(1, None);
        one.control(waits, &plan());
        sleep(LIMIT * 2).await;
        postgres.admin.batch_execute("COMMIT").await.unwrap();
        assert_eq!(one.reply(waits).await.unwrap()[0].num_rows(), 1);

        // What works on it does count.
        postgres.admin.batch_execute("BEGIN; LOCK TABLE main.items IN ACCESS EXCLUSIVE MODE").await.unwrap();
        let error = one.alone(1, &all_of(&["pg", "main", "items"])).await.unwrap_err();
        assert!(error.contains("longer than the 500ms"), "{error}");
        postgres.admin.batch_execute("COMMIT").await.unwrap();
    });
}
