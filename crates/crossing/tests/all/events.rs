//! What a host is told of what its clients do.

use async_trait::async_trait;
use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::ScalarValue;
use n6k_fusion_core::context::Context;
use n6k_fusion_core::database::{Answer, RpcFunction};
use n6k_fusion_core::memory::ServerMemory;
use n6k_fusion_crossing::event::{Event, Events, Kind, Outcome};
use n6k_fusion_crossing::frame::*;
use n6k_fusion_crossing::served::Served;
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{Memory, batch, row};
use n6k_fusion_testing::plans::{all_of, captured};
use n6k_fusion_testing::{run, serving_by};
use rmpv::Value;
use serde_json::json;
use tokio::sync::mpsc::Receiver;
use tokio::time::timeout;

const ITEMS: &[&str] = &["db", "main", "items"];

fn ann() -> Context {
    Arc::new([("sub".to_owned(), ScalarValue::from("ann"))].into())
}

struct Fails;

#[async_trait]
impl RpcFunction for Fails {
    async fn call(&self, _: Vec<(String, Value)>) -> Result<(SchemaRef, Answer), String> {
        Err("no such luck".to_owned())
    }
}

struct Host(Receiver<Event>);

impl Host {
    /// Three rows, served to a client that says it is ann.
    async fn start(idle: Option<Duration>) -> (Self, Client) {
        let (events, receiver) = Events::new();
        let rows = [1, 2, 3].map(|id| row(id, "n", 1.0, "x"));
        let memory = Memory::new(&rows).with_rpc("fails", Arc::new(Fails));
        let served = serving_by(Served::within(ServerMemory::default(), idle, events), [("db", Arc::new(memory) as _)]);
        (Self(receiver), Client::with_context(&served, ann(), &["db"]).await)
    }

    /// The next event of `kind`.
    async fn told(&mut self, kind: Kind) -> Event {
        loop {
            let event = timeout(Duration::from_secs(5), self.0.recv()).await.expect("no event").unwrap();
            assert_eq!(event.context, ann());
            if event.kind == kind {
                return event;
            }
        }
    }
}

fn said(event: &Event) -> (Option<&str>, Vec<&str>, Option<u64>, Outcome) {
    (event.verb, event.tables.iter().map(String::as_str).collect(), event.rows, event.outcome)
}

#[test]
fn statements_that_end_well() {
    run(async {
        let (mut host, mut client) = Host::start(None).await;
        client.alone(1, &all_of(ITEMS)).await.unwrap();
        let read = host.told(Kind::Statement).await;
        assert_eq!(said(&read), (Some("select"), vec!["db.main.items"], Some(3), Outcome::Ok));
        assert_eq!((read.catalog.as_deref(), &read.error, read.dropped), (Some("db"), &None, 0));
        assert!(read.started.elapsed().unwrap() >= read.duration);

        for (verb, rows) in [("insert", 2), ("update", 1), ("delete", 3)] {
            let link = client.link(1, None);
            match verb {
                "insert" => client.insert(link, "", &batch(&[8, 9].map(|id| row(id, "n", 1.0, "x")))).await.unwrap(),
                "update" => drop(client.run(link, &captured("update", &[])).await.unwrap()),
                _ => drop(client.run(link, &captured("delete", &[("condition", json!(null))])).await.unwrap()),
            }
            client.end(link, "ROLLBACK").await.unwrap();
            let wrote = host.told(Kind::Statement).await;
            assert_eq!(said(&wrote), (Some(verb), vec!["db.main.items"], Some(rows), Outcome::Ok));
        }
    });
}

/// Each way a transaction of two reads can end.
#[test]
fn transactions_are_told_of_once() {
    run(async {
        let ways = [
            ("COMMIT", "commit", Outcome::Ok),
            ("ROLLBACK", "rollback", Outcome::Ok),
            ("cancel", "rollback", Outcome::Cancelled),
            ("close", "rollback", Outcome::Cancelled),
            ("leave", "rollback", Outcome::Cancelled),
            ("fail", "rollback", Outcome::Error),
            ("wait", "rollback", Outcome::Idle),
        ];
        for (how, verb, outcome) in ways {
            let (mut host, mut client) = Host::start((how == "wait").then_some(Duration::from_millis(100))).await;
            let link = client.link(1, None);
            client.run(link, &all_of(ITEMS)).await.unwrap();
            client.run(link, &all_of(ITEMS)).await.unwrap();
            match how {
                "cancel" => client.on(FT_LINK_CANCEL, link, Vec::new()),
                "close" => client.on(FT_LINK_CLOSE, link, Vec::new()),
                "fail" => drop(client.run(link, &all_of(&["db", "main", "nope"])).await.unwrap_err()),
                "leave" | "wait" => {}
                end => client.end(link, end).await.unwrap(),
            }
            let client = (how != "leave").then_some(client);
            let ended = host.told(Kind::Transaction).await;
            assert_eq!((ended.verb, ended.outcome), (Some(verb), outcome), "{how}");
            assert_eq!(ended.error.is_some(), matches!(how, "fail" | "wait"), "{how}: {:?}", ended.error);
            drop(client);
            while let Some(event) = timeout(Duration::from_millis(200), host.0.recv()).await.ok().flatten() {
                assert_ne!(event.kind, Kind::Transaction, "{how}, twice");
            }
        }
    });
}

#[test]
fn statements_that_do_not() {
    run(async {
        let (mut host, mut client) = Host::start(Some(Duration::from_millis(200))).await;
        let error = client.alone(1, &all_of(&["db", "main", "nope"])).await.unwrap_err();
        let refused = host.told(Kind::Statement).await;
        assert_eq!((refused.outcome, refused.error), (Outcome::Error, Some(error)));

        // Each waits for rows that do not come.
        let insert = format!("PLAN\n0\n1\n0\n{}", captured("insert", &[]));
        let link = client.link(1, None);
        client.control(link, &insert);
        tokio::time::sleep(Duration::from_millis(50)).await;
        client.on(FT_LINK_CANCEL, link, Vec::new());
        let cancelled = host.told(Kind::Statement).await;
        assert_eq!(said(&cancelled), (Some("insert"), vec!["db.main.items"], Some(0), Outcome::Cancelled));

        let link = client.link(1, None);
        client.control(link, &insert);
        let idle = host.told(Kind::Statement).await;
        assert_eq!(said(&idle), (Some("insert"), vec!["db.main.items"], Some(0), Outcome::Idle));
        assert!(idle.error.unwrap().contains("rolled back"));
    });
}

#[test]
fn requests_and_the_connection() {
    run(async {
        let (mut host, mut client) = Host::start(None).await;
        let ask = |op: i64, rest: &[(&'static str, &str)]| {
            let mut request = vec![("t", FT_REQ.into()), ("id", 1.into()), ("ns", 1.into()), ("op", op.into())];
            request.extend(rest.iter().map(|(key, value)| (*key, Value::from(*value))));
            request
        };
        client.send(ask(OP_TABLES_LIST, &[]), &[]);
        let listed = host.told(Kind::Request).await;
        assert_eq!(said(&listed), (Some("list tables"), vec![], None, Outcome::Ok));
        client.send(ask(OP_TABLE_SCHEMA, &[("schema", "main"), ("table", "nope")]), &[]);
        let missing = host.told(Kind::Request).await;
        assert_eq!(said(&missing), (Some("describe"), vec!["db.main.nope"], None, Outcome::Error));
        client.send(ask(OP_RPC_SCALAR, &[("function", "fails")]), &[]);
        let failed = host.told(Kind::Request).await;
        assert_eq!(said(&failed), (Some("call"), vec!["db.main.fails"], None, Outcome::Error));
        assert!(failed.error.unwrap().contains("no such luck"));

        drop(client);
        assert_eq!(host.told(Kind::Connection).await.outcome, Outcome::Ok);

        let (mut host, mut client) = Host::start(None).await;
        client.raw(b"junk").unwrap_err();
        let broken = host.told(Kind::Connection).await;
        assert!(broken.outcome == Outcome::Error && broken.error.is_some());
    });
}

/// 1,024 wait, and the next one the host takes tells of the rest.
#[test]
fn events_the_host_does_not_take_are_dropped_and_counted() {
    run(async {
        let (mut host, mut client) = Host::start(None).await;
        let ask = |client: &mut Client| {
            let request = vec![("t", FT_REQ.into()), ("id", 1.into()), ("ns", 1.into()), ("op", OP_SCHEMA_LIST.into())];
            client.send(request, &[]);
        };
        (0..1030).for_each(|_| ask(&mut client));
        for _ in 0..1024 {
            assert_eq!(host.told(Kind::Request).await.dropped, 0);
        }
        ask(&mut client);
        assert_eq!(host.told(Kind::Request).await.dropped, 6);
        ask(&mut client);
        assert_eq!(host.told(Kind::Request).await.dropped, 0);
    });
}
