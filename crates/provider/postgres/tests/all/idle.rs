//! A transaction that waits too long for its client ends.

use std::sync::Arc;
use std::time::Duration;

use n6k_fusion_common::memory::ServerMemory;
use n6k_fusion_crossing::frame::{FT_LINK_END, FT_STREAM_END};
use n6k_fusion_crossing::served::Served;
use n6k_fusion_testing::client::{Client, Link, ROWS, ipc, payload};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Row, batch, row};
use n6k_fusion_testing::plans::{all_of, captured};
use n6k_fusion_testing::{assert_memory_released, run, serving_until_idle};

use crate::upstream::InPostgres;

const TIMEOUT: Duration = Duration::from_millis(300);
const ITEMS: &[&str] = &["pg", "main", "items"];

fn new(id: i64) -> Row {
    row(id, "new", 1.0, "x")
}

async fn start(held: &[Row]) -> (InPostgres, Arc<Served>, Client) {
    let postgres = InPostgres::make(held).await;
    let served = serving_until_idle(ServerMemory::default(), Some(TIMEOUT), [("pg", postgres.provider())]);
    let client = Client::new(&served, &["pg"]).await;
    (postgres, served, client)
}

/// Waits for `link` to be ended for being idle.
async fn ended(client: &mut Client, link: Link) {
    loop {
        let (header, _) = client.recv().await;
        if header.frame_type() == FT_LINK_END {
            assert_eq!(header.int("link"), Some(link.1));
            let error = header.str("exception_message").expect("ended without an error");
            assert!(error.contains("for its client, so it was rolled back"), "{error}");
            return;
        }
    }
}

#[test]
fn transaction_without_a_next_statement_lets_go_of_its_connection_and_locks() {
    run(async {
        let (postgres, served, mut client) = start(&[new(1)]).await;
        let link = client.link(1, None);
        client.run(link, &captured("update", &[("condition", serde_json::Value::Null)])).await.unwrap();
        assert_eq!(postgres.count_open_transactions().await, 1);
        ended(&mut client, link).await;
        postgres.settles().await;
        postgres.admin.batch_execute("UPDATE main.items SET price = 7").await.unwrap();
        assert_eq!(postgres.stored().await, [row(1, "new", 7.0, "x")]);

        client.control(link, "COMMIT");
        client.still_answers().await;
        assert!(client.answered().is_none());
        assert_eq!(client.alone(1, &all_of(ITEMS)).await.unwrap()[0].num_rows(), 1);
        assert_memory_released(&served).await;
    });
}

#[test]
fn insert_whose_rows_stop_coming_is_ended() {
    run(async {
        let (postgres, served, mut client) = start(&[]).await;
        let link = client.link(1, None);
        client.control(link, &format!("PLAN\n0\n1\n0\n{}", captured("insert", &[])));
        client.data(link, ROWS, true, &payload("0 0 0 0", &ipc(&batch(&[new(1)]))));
        client.data(link, ROWS, false, &[0; 1000]);
        ended(&mut client, link).await;
        client.on(FT_STREAM_END, link, vec![("stream", ROWS.into())]);
        client.still_answers().await;
        postgres.settles().await;
        assert_eq!(postgres.stored().await, []);
        assert_memory_released(&served).await;
    });
}

/// The client never gives credit: 8 frames, and the server waits.
#[test]
fn read_whose_client_takes_no_more_is_ended() {
    run(async {
        let (postgres, _, mut client) = start(&[]).await;
        let fill = "INSERT INTO main.items SELECT i, 'n', 1, 'x' FROM generate_series(1, 50000) i";
        postgres.admin.batch_execute(fill).await.unwrap();
        let link = client.link(1, None);
        client.control(link, &format!("PLAN\n0\n1\n0\n{}", all_of(ITEMS)));
        ended(&mut client, link).await;
        postgres.settles().await;
    });
}

#[test]
fn transaction_that_waits_for_postgres_is_left_alone() {
    run(async {
        let (postgres, _, mut client) = start(&[new(1)]).await;
        postgres.admin.batch_execute("BEGIN; UPDATE main.items SET name = 'theirs'").await.unwrap();
        let link = client.link(1, None);
        client.control(link, &format!("PLAN\n0\n1\n0\n{}", captured("insert", &[])));
        // Waits for the row of the same key in the other transaction to be kept or not.
        postgres.admin.batch_execute("INSERT INTO main.items VALUES (2, 'theirs', 1, 'x')").await.unwrap();
        client.data(link, ROWS, true, &payload("0 0 0 0", &ipc(&batch(&[new(2)]))));
        client.on(FT_STREAM_END, link, vec![("stream", ROWS.into())]);
        tokio::time::sleep(TIMEOUT * 4).await;
        postgres.admin.batch_execute("ROLLBACK").await.unwrap();
        client.reply(link).await.unwrap();
        client.end(link, "COMMIT").await.unwrap();
        assert_eq!(postgres.stored().await, [new(1), new(2)]);
    });
}
