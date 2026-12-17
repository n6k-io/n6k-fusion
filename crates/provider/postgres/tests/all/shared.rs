//! `txn` on `LINK_OPEN`: links of one client transaction share its Postgres transaction.

use std::sync::Arc;

use datafusion::arrow::record_batch::RecordBatch;
use n6k_fusion_crossing::frame::{FT_LINK_CANCEL, FT_LINK_CLOSE, FT_STREAM_END};
use n6k_fusion_crossing::served::Served;
use n6k_fusion_testing::client::{Client, Link, ROWS, ipc, payload};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Memory, Row, batch, row};
use n6k_fusion_testing::plans::{self, captured};
use n6k_fusion_testing::{run, serving};

use crate::upstream::InPostgres;

const DB: i64 = 1;
const PG: i64 = 2;

fn held() -> Vec<Row> {
    (1..=3).map(|id| row(id, "n", 1.0, "x")).collect()
}

async fn start() -> (InPostgres, Arc<Served>, Client) {
    let postgres = InPostgres::make(&held()).await;
    let served = serving([("db", Arc::new(Memory::new(&[]))), ("pg", postgres.database())]);
    let client = Client::new(&served, &["db", "pg"]).await;
    (postgres, served, client)
}

fn counted(rows: Vec<RecordBatch>) -> usize {
    rows.iter().map(RecordBatch::num_rows).sum()
}

async fn count_items(client: &mut Client, link: Link) -> Result<usize, String> {
    client.run(link, &plans::all_of(&["pg", "main", "items"])).await.map(counted)
}

async fn count_items_and_end_transaction(client: &mut Client, link: Link) -> Result<usize, String> {
    client.control(link, &format!("PLAN\n1\n1\n0\n{}", plans::all_of(&["pg", "main", "items"])));
    client.reply(link).await.map(counted)
}

async fn insert(client: &mut Client, link: Link) -> Result<(), String> {
    client.insert(link, "", &batch(&[row(4, "dee", 1.0, "x")])).await
}

impl InPostgres {
    /// Outside the client's transaction.
    async fn add_item(&self) {
        self.admin.execute("INSERT INTO main.items VALUES (4, 'dee', 1, 'x')", &[]).await.unwrap();
    }
}

#[test]
fn links_of_one_transaction_share_a_snapshot() {
    run(async {
        let (postgres, _, mut client) = start().await;
        let (on_pg, on_db) = (client.link(PG, Some("a")), client.link(DB, Some("a")));
        assert_eq!(count_items(&mut client, on_pg).await, Ok(3));
        postgres.add_item().await;
        assert_eq!(count_items(&mut client, on_db).await, Ok(3));
        assert_eq!(postgres.count_open_transactions().await, 1);
        client.end(on_db, "COMMIT").await.unwrap();
        client.end(on_pg, "COMMIT").await.unwrap();
        postgres.settles().await;
    });
}

#[test]
fn other_transactions_on_the_socket_are_apart() {
    run(async {
        let (postgres, _, mut client) = start().await;
        let first = client.link(PG, Some("a"));
        assert_eq!(count_items(&mut client, first).await, Ok(3));
        postgres.add_item().await;
        for txn in [Some("b"), None] {
            let link = client.link(DB, txn);
            assert_eq!(count_items(&mut client, link).await, Ok(4));
        }
        assert_eq!(count_items(&mut client, first).await, Ok(3));
        assert_eq!(postgres.count_open_transactions().await, 3);
    });
}

#[test]
fn same_id_on_another_socket_is_apart() {
    run(async {
        let (postgres, served, mut client) = start().await;
        let link = client.link(PG, Some("a"));
        assert_eq!(count_items(&mut client, link).await, Ok(3));
        postgres.add_item().await;
        let mut other = Client::new(&served, &["db", "pg"]).await;
        let link = other.link(PG, Some("a"));
        assert_eq!(count_items(&mut other, link).await, Ok(4));
    });
}

#[test]
fn rollback_on_one_link_ends_it_for_all() {
    run(async {
        let (postgres, _, mut client) = start().await;
        let (on_pg, on_db) = (client.link(PG, Some("a")), client.link(DB, Some("a")));
        count_items(&mut client, on_pg).await.unwrap();
        count_items(&mut client, on_db).await.unwrap();
        client.end(on_db, "ROLLBACK").await.unwrap();
        postgres.settles().await;
        assert!(client.end(on_pg, "COMMIT").await.unwrap_err().contains("rolled back"));
    });
}

#[test]
fn statement_after_the_rollback_is_refused() {
    run(async {
        let (postgres, _, mut client) = start().await;
        let (on_pg, on_db) = (client.link(PG, Some("a")), client.link(DB, Some("a")));
        count_items(&mut client, on_pg).await.unwrap();
        client.on(FT_LINK_CANCEL, on_pg, Vec::new());
        assert_eq!(client.reply(on_pg).await.unwrap_err(), "cancelled");
        postgres.settles().await;
        assert!(count_items(&mut client, on_db).await.unwrap_err().contains("rolled back"));
    });
}

#[test]
fn closing_one_link_unfinished_rolls_back() {
    run(async {
        let (postgres, _, mut client) = start().await;
        let (on_pg, on_db) = (client.link(PG, Some("a")), client.link(DB, Some("a")));
        insert(&mut client, on_pg).await.unwrap();
        count_items(&mut client, on_db).await.unwrap();
        client.on(FT_LINK_CLOSE, on_pg, Vec::new());
        postgres.settles().await;
        assert_eq!(postgres.stored().await, held());
    });
}

/// A link whose only statement ends it, as an autocommit write's reads may be.
#[test]
fn single_statement_does_not_end_the_others() {
    run(async {
        let (postgres, _, mut client) = start().await;
        let (on_pg, on_db) = (client.link(PG, Some("a")), client.link(DB, Some("a")));
        assert_eq!(count_items(&mut client, on_pg).await, Ok(3));
        postgres.add_item().await;
        assert_eq!(count_items_and_end_transaction(&mut client, on_db).await, Ok(3));
        assert_eq!(postgres.count_open_transactions().await, 1);
        assert_eq!(count_items(&mut client, on_pg).await, Ok(3));
        client.end(on_pg, "COMMIT").await.unwrap();
        postgres.settles().await;
    });
}

#[test]
fn last_statement_can_commit() {
    run(async {
        let (postgres, _, mut client) = start().await;
        let link = client.link(PG, Some("a"));
        insert(&mut client, link).await.unwrap();
        assert_eq!(count_items_and_end_transaction(&mut client, link).await, Ok(4));
        postgres.settles().await;
        assert_eq!(postgres.stored().await.len(), 4);
    });
}

#[test]
fn insert_is_seen_by_the_other_link() {
    run(async {
        let (postgres, _, mut client) = start().await;
        let (on_pg, on_db) = (client.link(PG, Some("a")), client.link(DB, Some("a")));
        insert(&mut client, on_pg).await.unwrap();
        assert_eq!(count_items(&mut client, on_db).await, Ok(4));
        let apart = client.link(DB, Some("b"));
        assert_eq!(count_items(&mut client, apart).await, Ok(3));
        assert_eq!(postgres.stored().await, held());
        client.end(on_pg, "COMMIT").await.unwrap();
        assert_eq!(postgres.stored().await.len(), 4);
    });
}

#[test]
fn rollback_on_the_other_link_undoes_an_insert() {
    run(async {
        let (postgres, _, mut client) = start().await;
        let (on_pg, on_db) = (client.link(PG, Some("a")), client.link(DB, Some("a")));
        insert(&mut client, on_pg).await.unwrap();
        client.end(on_db, "ROLLBACK").await.unwrap();
        client.end(on_pg, "COMMIT").await.unwrap_err();
        postgres.settles().await;
        assert_eq!(postgres.stored().await, held());
    });
}

#[test]
fn insert_that_ends_its_transaction_commits() {
    run(async {
        for txn in [Some("a"), None] {
            let (postgres, _, mut client) = start().await;
            let link = client.link(PG, txn);
            client.control(link, &format!("PLAN\n1\n1\n0\n{}", captured("insert", &[])));
            client.data(link, ROWS, true, &payload("0 0 0 0", &ipc(&batch(&[row(4, "dee", 1.0, "x")]))));
            client.on(FT_STREAM_END, link, vec![("stream", ROWS.into())]);
            client.reply(link).await.unwrap();
            postgres.settles().await;
            assert_eq!(postgres.stored().await.len(), 4, "{txn:?}");
        }
    });
}
