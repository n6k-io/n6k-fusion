//! Databases that a server serves before it has opened them.

use std::sync::Arc;
use std::time::Duration;

use n6k_fusion_core::database::Database;
use n6k_fusion_core::datafusion_common::ScalarValue;
use n6k_fusion_core::grants::{Governed, GrantSpec, Include};
use n6k_fusion_crossing::frame::*;
use n6k_fusion_crossing::served::{Entry, Served};
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{Memory, row};
use n6k_fusion_testing::plans;
use n6k_fusion_testing::{run, serving};

fn database() -> Arc<dyn Database> {
    Arc::new(Memory::new(&[row(2, "b", 2.0, "y")]))
}

/// `db` is open, and `late` is not yet.
fn served() -> (Arc<Served>, Arc<Entry>) {
    let served = serving([("db", database())]);
    let late = served.add("late", Vec::new()).unwrap();
    (served, late)
}

async fn reads(client: &mut Client, ns: i64) -> Result<usize, String> {
    let rows = client.alone(ns, &plans::all_of(&["main", "items"])).await;
    while client.answered().is_some() {}
    rows.map(|batches| batches.iter().map(|batch| batch.num_rows()).sum())
}

#[test]
fn pending_until_it_is_open() {
    run(async {
        let (served, late) = served();
        let mut client = Client::new(&served, &["db"]).await;
        for pending in [client.open(2, "late").await, client.recv().await.0] {
            assert_eq!((pending.frame_type(), pending.int("ns")), (FT_OPEN_PENDING, Some(2)));
        }
        assert_eq!(reads(&mut client, 1).await, Ok(1));
        assert!(served.opened("late", &late, database()));
        let ack = client.recv().await.0;
        assert_eq!((ack.frame_type(), ack.int("ns")), (FT_OPEN_ACK, Some(2)));
        assert_eq!(ack.strings("capabilities"), ["catalog_plans"]);
        assert_eq!(reads(&mut client, 2).await, Ok(1));
    });
}

#[test]
fn failure_is_told_to_those_who_wait_and_those_who_come_later() {
    run(async {
        let (served, late) = served();
        let mut client = Client::new(&served, &["db"]).await;
        assert_eq!(client.open(2, "late").await.frame_type(), FT_OPEN_PENDING);
        assert!(served.failed("late", &late, "late: no luck".to_owned()));
        let waited = client.recv().await.0;
        for said in [waited, client.open(2, "late").await] {
            assert_eq!((said.frame_type(), said.str("exception_message")), (FT_OPEN_ERR, Some("late: no luck")));
        }
        assert_eq!(reads(&mut client, 1).await, Ok(1));
    });
}

#[test]
fn removed_while_a_client_waits() {
    run(async {
        let (served, late) = served();
        let mut client = Client::new(&served, &["db"]).await;
        client.open(2, "late").await;
        served.remove("late").unwrap();
        assert_eq!(client.recv().await.0.int("op"), Some(OP_CATALOGS_CHANGED));
        let said = client.recv().await.0;
        assert_eq!(said.frame_type(), FT_OPEN_ERR);
        assert!(said.str("exception_message").unwrap().contains("no database named late"));
        let newer = served.add("late", Vec::new()).unwrap();
        assert!(!served.opened("late", &late, database()));
        assert!(!served.failed("late", &late, String::new()));
        assert!(served.opened("late", &newer, database()));
    });
}

#[test]
fn client_that_stops_waiting_hears_no_more() {
    run(async {
        let (served, late) = served();
        let mut client = Client::new(&served, &["db"]).await;
        client.open(2, "late").await;
        let twice = client.open(2, "late").await;
        assert_eq!(twice.str("exception_message"), Some("ns is already open"));
        client.send(vec![("t", FT_CANCEL.into()), ("ns", 2.into()), ("id", 0.into())], &[]);
        served.opened("late", &late, database());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(client.answered().is_none());
        assert_eq!(client.open(2, "late").await.frame_type(), FT_OPEN_ACK);
    });
}

#[test]
fn client_that_leaves_is_let_go_of() {
    run(async {
        let (served, _late) = served();
        let held = Arc::strong_count(&served);
        let mut client = Client::new(&served, &[]).await;
        client.open(1, "late").await;
        drop(client);
        for _ in 0..200 {
            if Arc::strong_count(&served) == held {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the server still waits for it");
    });
}

#[test]
fn one_that_is_not_there_for_a_client_says_so_at_once() {
    run(async {
        let served = serving([]);
        served.add("late", vec![Include::new("$sub = 'hr'").unwrap()]).unwrap();
        let mut client = Client::new(&served, &[]).await;
        let said = client.open(1, "late").await;
        assert_eq!(said.frame_type(), FT_OPEN_ERR);
        assert_eq!(said.str("exception_message"), Some("this server has no database named late"));
    });
}

#[test]
fn grant_that_needs_more_of_the_context_refuses_once_it_is_open() {
    run(async {
        let (served, late) = served();
        let mut client = Client::new(&served, &[]).await;
        client.open(1, "late").await;
        let own = GrantSpec::new("main", "items", "select", Some("name = $sub"));
        served.opened("late", &late, Arc::new(Governed::new(database(), vec![own]).unwrap()));
        let said = client.recv().await.0;
        assert_eq!(said.frame_type(), FT_OPEN_ERR);
        assert!(said.str("exception_message").unwrap().contains("sub"));
        let context = Arc::new([("sub".to_owned(), ScalarValue::from("b"))].into());
        Client::with_context(&served, context, &["late"]).await;
    });
}

#[test]
fn few_may_be_waited_for_at_once() {
    run(async {
        let (served, _late) = served();
        let mut client = Client::new(&served, &[]).await;
        let mut refused = 0;
        for ns in 1..=100 {
            let said = client.open(ns, "late").await;
            refused += usize::from(said.frame_type() == FT_OPEN_ERR);
        }
        assert_eq!(refused, 100 - 64);
        client.still_answers().await;
    });
}

#[test]
fn statement_on_one_that_is_opened_again() {
    run(async {
        let (served, _) = served();
        let mut client = Client::new(&served, &["db"]).await;
        served.remove("db").unwrap();
        let again = served.add("db", Vec::new()).unwrap();
        while client.answered().is_some() {}
        let error = reads(&mut client, 1).await.unwrap_err();
        assert!(error.contains("db is not open yet"), "{error}");
        served.opened("db", &again, database());
        assert_eq!(reads(&mut client, 1).await, Ok(1));
    });
}

#[test]
fn table_of_another_database_that_failed_says_why() {
    run(async {
        let served = serving([("db", database()), ("other", database())]);
        let mut client = Client::new(&served, &["db", "other"]).await;
        served.fail("other", "other: the disk is gone".to_owned()).unwrap();
        assert_eq!(client.recv().await.0.int("op"), Some(OP_CATALOG_INVALIDATED));
        for plan in
            [plans::all_of(&["other", "main", "items"]), plans::captured("insert", &[("catalog", "other".into())])]
        {
            let error = client.alone(1, &plan).await.unwrap_err();
            assert!(error.contains("the disk is gone"), "{error}");
        }
    });
}
