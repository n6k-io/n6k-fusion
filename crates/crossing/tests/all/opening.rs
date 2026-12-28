//! Databases that a server serves before it has opened them.

use std::sync::Arc;
use std::time::Duration;

use n6k_fusion_common::context::{self, Context};
use n6k_fusion_crossing::frame::*;
use n6k_fusion_crossing::served::{Served, ServedDatabase};
use n6k_fusion_protocol::provider::{GrantSpec, Provider};
use n6k_fusion_scan::grants::Include;
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{Memory, batch, granted, holding, row};
use n6k_fusion_testing::plans;
use n6k_fusion_testing::{run, serving};

fn database() -> Arc<dyn Provider> {
    holding(&[row(2, "b", 2.0, "y")])
}

/// `db` is open, and `late` is not yet.
fn served() -> (Arc<Served>, Arc<ServedDatabase>) {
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
        assert!(served.finish_opening("late", &late, database()));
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
        assert!(served.fail_opening("late", &late, "late: no luck".to_owned()));
        let waited = client.recv().await.0;
        for said in [waited, client.open(2, "late").await] {
            assert_eq!((said.frame_type(), said.str("exception_message")), (FT_OPEN_ERR, Some("late: no luck")));
        }
        assert_eq!(reads(&mut client, 1).await, Ok(1));
    });
}

#[test]
fn replaced_while_a_client_waits() {
    run(async {
        let (served, late) = served();
        let mut client = Client::new(&served, &["db"]).await;
        assert_eq!(client.open(2, "late").await.frame_type(), FT_OPEN_PENDING);
        served.replace_with_include("late", database(), Vec::new()).unwrap();
        assert_eq!(client.recv().await.0.frame_type(), FT_OPEN_ACK);
        assert!(!served.finish_opening("late", &late, database()));
        assert!(!served.fail_opening("late", &late, String::new()));
        assert_eq!(reads(&mut client, 2).await, Ok(1));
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
        assert!(!served.finish_opening("late", &late, database()));
        assert!(!served.fail_opening("late", &late, String::new()));
        assert!(served.finish_opening("late", &newer, database()));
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
        served.finish_opening("late", &late, database());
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
        served.add("late", vec![Box::new(Include::new("$sub = 'hr'").unwrap())]).unwrap();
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
        served.finish_opening("late", &late, granted(Memory::new(&[row(2, "b", 2.0, "y")]), vec![own]));
        let said = client.recv().await.0;
        assert_eq!(said.frame_type(), FT_OPEN_ERR);
        assert!(said.str("exception_message").unwrap().contains("sub"));
        let context = Arc::new([("sub".to_owned(), "b".into())].into());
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
        served.finish_opening("db", &again, database());
        assert_eq!(client.recv().await.0.int("op"), Some(OP_CATALOG_INVALIDATED));
        assert_eq!(reads(&mut client, 1).await, Ok(1));
    });
}

fn only(sql: &str) -> Vec<Box<dyn context::Include>> {
    vec![Box::new(Include::new(sql).unwrap())]
}

#[test]
fn replaced_with_another_include_serves_the_next_statement() {
    run(async {
        let (served, _) = served();
        let mut client = Client::new(&served, &["db"]).await;
        assert_eq!(reads(&mut client, 1).await, Ok(1));
        let two = holding(&[row(2, "b", 2.0, "y"), row(3, "c", 3.0, "y")]);
        served.replace_with_include("db", two, Vec::new()).unwrap();
        assert_eq!(client.recv().await.0.int("op"), Some(OP_CATALOG_INVALIDATED));
        assert_eq!(reads(&mut client, 1).await, Ok(2));
        assert!(served.replace_with_include("nope", database(), Vec::new()).is_err());
    });
}

#[test]
fn another_include_is_told_to_those_who_gain_or_lose_it() {
    run(async {
        let served = serving([("db", database())]);
        let of = |sub: &str| Context::new([("sub".to_owned(), sub.into())].into());
        let mut hr = Client::with_context(&served, of("hr"), &["db"]).await;
        let mut ann = Client::with_context(&served, of("ann"), &["db"]).await;
        let lists = |client: &mut Client| -> Vec<Vec<String>> {
            std::iter::from_fn(|| client.answered())
                .filter(|(header, _)| header.int("op") == Some(OP_CATALOGS_CHANGED))
                .map(|(header, _)| header.strings("catalogs"))
                .collect()
        };
        served.replace_with_include("db", database(), only("$sub = 'hr'")).unwrap();
        assert_eq!((lists(&mut hr), lists(&mut ann)), (vec![], vec![vec![]]));
        assert_eq!(reads(&mut hr, 1).await, Ok(1));
        assert!(reads(&mut ann, 1).await.unwrap_err().contains("no database named db"));

        served.replace_with_include("db", database(), Vec::new()).unwrap();
        assert_eq!((lists(&mut hr), lists(&mut ann)), (vec![], vec![vec!["db".to_owned()]]));
        assert_eq!(reads(&mut ann, 1).await, Ok(1));
    });
}

#[test]
fn table_of_another_database_that_failed_says_why() {
    run(async {
        let served = serving([("db", database()), ("other", database())]);
        let mut client = Client::new(&served, &["db", "other"]).await;
        served.fail("other", "other: the disk is gone".to_owned()).unwrap();
        assert_eq!(client.recv().await.0.int("op"), Some(OP_CATALOG_INVALIDATED));

        let error = client.alone(1, &plans::all_of(&["other", "main", "items"])).await.unwrap_err();
        assert!(error.contains("the disk is gone"), "{error}");

        let link = client.link(1, None);
        let error = client.insert(link, "other", &batch(&[row(3, "c", 3.0, "x")])).await.unwrap_err();
        assert!(error.contains("the disk is gone"), "{error}");
    });
}

/// Has `catalogs` open, and was granted `capabilities`.
async fn offering(served: &Arc<Served>, capabilities: &[&str], catalogs: &[&str]) -> Client {
    let mut client = Client::silent(served, Context::default());
    let hello = vec![("t", FT_HELLO.into()), ("protocol_version", PROTOCOL_VERSION.into())];
    client.send([hello, vec![("capabilities", strings(capabilities))]].concat(), &[]);
    assert_eq!(client.recv().await.0.strings("capabilities"), capabilities);
    for (catalog, ns) in catalogs.iter().zip([4, 7]) {
        assert_eq!(client.open(ns, catalog).await.frame_type(), FT_OPEN_ACK);
    }
    client
}

fn pushed(client: &mut Client) -> Vec<(Option<i64>, Option<String>, Vec<String>)> {
    std::iter::from_fn(|| client.answered())
        .filter(|(header, _)| header.int("op") == Some(OP_CATALOG_INVALIDATED))
        .map(|(header, _)| (header.int("ns"), header.str("catalog").map(str::to_owned), header.strings("schemas")))
        .collect()
}

#[test]
fn attached_invalidations_name_the_catalog_once_for_a_socket() {
    run(async {
        let served = serving([("db", database()), ("other", database())]);
        let main = || vec!["main".to_owned()];
        let tagged = |name: &str| (Some(4), Some(name.to_owned()), main());
        let mut both = offering(&served, &[CAP_ATTACHED_INVALIDATIONS], &["db", "other"]).await;
        let mut one = offering(&served, &[CAP_ATTACHED_INVALIDATIONS], &["db"]).await;
        let mut none_open = offering(&served, &[CAP_ATTACHED_INVALIDATIONS], &[]).await;
        let mut without = offering(&served, &[], &["db", "other"]).await;

        served.replace("other", database()).unwrap();
        assert_eq!(pushed(&mut both), [(Some(7), None, main()), tagged("other")]);
        assert_eq!(pushed(&mut one), [tagged("other")]);
        assert_eq!(pushed(&mut none_open), [(None, Some("other".to_owned()), main())]);
        assert_eq!(pushed(&mut without), [(Some(7), None, main())]);

        served.fail("other", "gone".to_owned()).unwrap();
        assert_eq!(pushed(&mut one), [tagged("other")]);
    });
}

#[test]
fn attached_invalidations_name_a_catalog_that_is_opened_again() {
    run(async {
        let served = serving([("db", database()), ("other", database())]);
        let mut client = offering(&served, &[CAP_ATTACHED_INVALIDATIONS], &["other"]).await;
        served.remove("db").unwrap();
        let removed = served.add("db", Vec::new()).unwrap();
        served.remove("db").unwrap();
        let again = served.add("db", Vec::new()).unwrap();
        assert!(!served.finish_opening("db", &removed, database()));
        assert_eq!(pushed(&mut client), []);

        assert!(served.finish_opening("db", &again, database()));
        assert_eq!(pushed(&mut client), [(Some(4), Some("db".to_owned()), vec!["main".to_owned()])]);
        assert_eq!(client.open(7, "db").await.frame_type(), FT_OPEN_ACK);
        assert_eq!(reads(&mut client, 7).await, Ok(1));
    });
}

#[test]
fn attached_invalidations_name_a_catalog_that_fails_to_open_again() {
    run(async {
        let served = serving([("db", database()), ("other", database())]);
        let mut one = offering(&served, &[CAP_ATTACHED_INVALIDATIONS], &["other"]).await;
        let mut both = offering(&served, &[CAP_ATTACHED_INVALIDATIONS], &["db", "other"]).await;
        let mut without = offering(&served, &[], &["db", "other"]).await;
        served.remove("db").unwrap();
        let again = served.add("db", Vec::new()).unwrap();
        assert!(served.fail_opening("db", &again, "db: no luck".to_owned()));
        let tagged = || (Some(4), Some("db".to_owned()), Vec::new());
        assert_eq!(pushed(&mut one), [tagged()]);
        assert_eq!(pushed(&mut both), [(Some(4), None, Vec::new()), tagged()]);
        assert_eq!(pushed(&mut without), [(Some(4), None, Vec::new())]);
        assert_eq!(reads(&mut both, 4).await, Err("db: no luck".to_owned()));
        assert_eq!(one.open(7, "db").await.str("exception_message"), Some("db: no luck"));
    });
}

#[test]
fn attached_invalidations_tell_nothing_of_a_catalog_that_is_not_for_the_client() {
    run(async {
        let served = serving([("db", database())]);
        let secret = served.add("secret", vec![Box::new(Include::new("$sub = 'hr'").unwrap())]).unwrap();
        served.finish_opening("secret", &secret, database());
        let mut client = offering(&served, &[CAP_ATTACHED_INVALIDATIONS], &["db"]).await;
        served.replace("secret", database()).unwrap();
        assert_eq!(pushed(&mut client), []);
    });
}
