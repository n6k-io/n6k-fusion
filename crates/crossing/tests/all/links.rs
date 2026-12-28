//! A link that is closed, cancelled or spoken to while its transaction commits, or just after a statement.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use n6k_fusion_common::memory::ServerMemory;
use n6k_fusion_crossing::event::{Event, Events, Kind, Outcome};
use n6k_fusion_crossing::frame::*;
use n6k_fusion_crossing::served::Served;
use n6k_fusion_protocol::provider::{Change, Commits, Error, Provider, Rows, Transaction, Written};
use n6k_fusion_protocol::substrait::proto::Plan;
use n6k_fusion_testing::client::{CONTROL, Client, Link, payload};
use n6k_fusion_testing::memory::holding;
use n6k_fusion_testing::plans::{all_of, captured};
use n6k_fusion_testing::wrapped::Wrapped;
use n6k_fusion_testing::{run, run_paused, serving_by};
use rmpv::Value;
use tokio::sync::Notify;
use tokio::sync::mpsc::Receiver;
use tokio::time::timeout;

const ITEMS: &[&str] = &["db", "main", "items"];

#[derive(Default)]
struct Commit {
    begun: Notify,
    may_end: Notify,
    panics: AtomicBool,
    ended: AtomicUsize,
}

/// Its COMMIT takes until it is told to end.
struct Slow(Box<dyn Transaction>, Arc<Commit>);

#[async_trait]
impl Transaction for Slow {
    async fn read(&mut self, plan: Plan) -> Result<Rows, Error> {
        self.0.read(plan).await
    }

    async fn write(&mut self, change: Change) -> Result<Written, Error> {
        self.0.write(change).await
    }

    async fn call(&mut self, schema: &str, name: &str, args: Vec<(String, Value)>) -> Result<Rows, Error> {
        self.0.call(schema, name, args).await
    }

    async fn commit(self: Box<Self>) -> Result<(), Error> {
        self.1.begun.notify_one();
        self.1.may_end.notified().await;
        assert!(!self.1.panics.load(Ordering::SeqCst), "a bug");
        self.1.ended.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn rollback(self: Box<Self>) {
        self.0.rollback().await
    }
}

fn slow_to_commit(commit: &Arc<Commit>) -> Arc<dyn Provider> {
    let commit = Arc::clone(commit);
    Wrapped::provider(holding(&[]), Commits::Transactions, move |inner| Box::new(Slow(inner, Arc::clone(&commit))))
}

struct Host {
    commit: Arc<Commit>,
    events: Receiver<Event>,
}

impl Host {
    async fn start(idle: Option<Duration>) -> (Self, Client) {
        let commit = Arc::<Commit>::default();
        let (events, receiver) = Events::new();
        let served = Served::within(ServerMemory::default(), idle, events);
        let served = serving_by(served, [("db", slow_to_commit(&commit))]);
        let client = Client::new(&served, &["db"]).await;
        (Self { commit, events: receiver }, client)
    }

    /// How the next transaction to end did.
    async fn transaction(&mut self) -> (Option<&'static str>, Outcome) {
        loop {
            let event = timeout(Duration::from_secs(5), self.events.recv()).await.expect("no event").unwrap();
            if event.kind == Kind::Transaction {
                return (event.verb, event.outcome);
            }
        }
    }

    /// A link of transaction `a` that has written, and now commits.
    async fn committing(&self, client: &mut Client) -> Link {
        let link = client.link(1, Some("a"));
        client.run(link, &captured("update", &[])).await.unwrap();
        client.control(link, "COMMIT");
        timeout(Duration::from_secs(5), self.commit.begun.notified()).await.expect("no commit");
        link
    }
}

#[test]
fn commit_goes_on_when_every_link_of_its_transaction_is_closed() {
    run(async {
        let (mut host, mut client) = Host::start(None).await;
        let other = client.link(1, Some("a"));
        let link = host.committing(&mut client).await;
        client.on(FT_LINK_CLOSE, link, Vec::new());
        client.run(other, &all_of(ITEMS)).await.unwrap();
        client.on(FT_LINK_CLOSE, other, Vec::new());
        host.commit.may_end.notify_one();
        assert_eq!(host.transaction().await, (Some("commit"), Outcome::Ok));
        client.still_answers().await;
        assert!(client.answered().is_none());
    });
}

#[test]
fn commit_goes_on_when_its_link_is_cancelled() {
    run(async {
        let (mut host, mut client) = Host::start(None).await;
        let link = host.committing(&mut client).await;
        client.on(FT_LINK_CANCEL, link, Vec::new());
        host.commit.may_end.notify_one();
        client.reply(link).await.unwrap();
        assert_eq!(host.transaction().await, (Some("commit"), Outcome::Ok));
        assert_eq!(host.commit.ended.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn commit_goes_on_when_another_link_is_cancelled() {
    run(async {
        let (mut host, mut client) = Host::start(None).await;
        let other = client.link(1, Some("a"));
        let link = host.committing(&mut client).await;
        client.on(FT_LINK_CANCEL, other, Vec::new());
        assert_eq!(client.reply(other).await.unwrap_err(), "cancelled");
        host.commit.may_end.notify_one();
        client.reply(link).await.unwrap();
        assert_eq!(host.transaction().await, (Some("commit"), Outcome::Ok));
    });
}

#[test]
fn commit_goes_on_when_its_client_leaves() {
    run(async {
        let (mut host, mut client) = Host::start(None).await;
        host.committing(&mut client).await;
        drop(client);
        host.commit.may_end.notify_one();
        assert_eq!(host.transaction().await, (Some("commit"), Outcome::Ok));
        assert_eq!(host.commit.ended.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn statement_sent_while_its_link_commits_closes_the_socket() {
    run(async {
        let (mut host, mut client) = Host::start(None).await;
        let (ns, id) = host.committing(&mut client).await;
        let header = vec![
            ("t", FT_STREAM_DATA.into()),
            ("ns", ns.into()),
            ("link", id.into()),
            ("stream", CONTROL.into()),
            ("fin", true.into()),
        ];
        let plan = format!("PLAN\n0\n1\n0\n{}", all_of(ITEMS));
        let error = client.raw(&encode(header, &payload(&plan, &[]))).unwrap_err();
        assert!(error.to_string().contains("while its transaction ends"), "{error}");
        drop(client);
        host.commit.may_end.notify_one();
        assert_eq!(host.transaction().await, (Some("commit"), Outcome::Ok));
    });
}

#[test]
fn commit_that_panics_is_an_error() {
    run(async {
        let (mut host, mut client) = Host::start(None).await;
        host.commit.panics.store(true, Ordering::SeqCst);
        let link = host.committing(&mut client).await;
        host.commit.may_end.notify_one();
        assert!(client.reply(link).await.unwrap_err().contains("may or may not be saved"));
        assert_eq!(host.transaction().await, (Some("commit"), Outcome::Error));
    });
}

/// It waits for the database, not for its client.
#[test]
fn commit_that_takes_long_is_not_idle() {
    run_paused(async {
        let (mut host, mut client) = Host::start(Some(Duration::from_millis(100))).await;
        let link = host.committing(&mut client).await;
        tokio::time::sleep(Duration::from_millis(400)).await;
        host.commit.may_end.notify_one();
        client.reply(link).await.unwrap();
        while client.recv().await.0.frame_type() != FT_LINK_END {}
        assert_eq!(host.transaction().await, (Some("commit"), Outcome::Ok));
    });
}

/// The client may cancel a link as soon as it has `DONE`, before the statement's task is over.
#[test]
fn link_cancelled_just_after_done_ends_once() {
    run(async {
        let (mut host, mut client) = Host::start(None).await;
        for _ in 0..200 {
            let link = client.link(1, None);
            client.run(link, &all_of(ITEMS)).await.unwrap();
            client.on(FT_LINK_CANCEL, link, Vec::new());
            let (end, _) = client.recv().await;
            assert_eq!((end.frame_type(), end.str("exception_message")), (FT_LINK_END, Some("cancelled")));
            client.on(FT_LINK_CLOSE, link, Vec::new());
            assert_eq!(host.transaction().await, (Some("rollback"), Outcome::Cancelled));
        }
        client.still_answers().await;
        assert!(client.answered().is_none());
    });
}

#[test]
fn link_that_ended_for_being_idle_takes_nothing_more() {
    run_paused(async {
        let (mut host, mut client) = Host::start(Some(Duration::from_millis(100))).await;
        let link = client.link(1, None);
        client.run(link, &all_of(ITEMS)).await.unwrap();
        assert!(client.reply(link).await.unwrap_err().contains("rolled back"));
        assert_eq!(host.transaction().await, (Some("rollback"), Outcome::Idle));
        for frame in ["COMMIT", "PLAN\n1\n1\n0\n{}"] {
            client.control(link, frame);
        }
        client.on(FT_LINK_CANCEL, link, Vec::new());
        client.still_answers().await;
        assert!(client.answered().is_none());
    });
}

/// `a` is kept by the link it was ended on, which the client has not closed yet.
#[test]
fn link_opened_on_a_transaction_that_was_idle_is_told() {
    run_paused(async {
        let (mut host, mut client) = Host::start(Some(Duration::from_millis(100))).await;
        let first = client.link(1, Some("a"));
        client.run(first, &all_of(ITEMS)).await.unwrap();
        assert!(client.reply(first).await.unwrap_err().contains("rolled back"));
        assert_eq!(host.transaction().await, (Some("rollback"), Outcome::Idle));
        let second = client.link(1, Some("a"));
        client.control(second, &format!("PLAN\n0\n1\n0\n{}", all_of(ITEMS)));
        assert!(client.reply(second).await.unwrap_err().contains("idle for too long"));
    });
}

/// It reads in the transaction another link has open, which is that link's to commit.
#[test]
fn statement_alone_on_its_link_does_not_commit_what_another_has_open() {
    run(async {
        let (mut host, mut client) = Host::start(None).await;
        let first = client.link(1, Some("a"));
        client.run(first, &all_of(ITEMS)).await.unwrap();
        let second = client.link(1, Some("a"));
        host.commit.may_end.notify_one();
        client.control(second, &format!("PLAN\n1\n1\n0\n{}", all_of(ITEMS)));
        client.reply(second).await.unwrap();
        assert_eq!(host.commit.ended.load(Ordering::SeqCst), 0);
        client.run(first, &all_of(ITEMS)).await.unwrap();
        client.end(first, "COMMIT").await.unwrap();
        assert_eq!(host.commit.ended.load(Ordering::SeqCst), 1);
        assert_eq!(host.transaction().await, (Some("commit"), Outcome::Ok));
    });
}

#[test]
fn commit_of_a_statement_alone_goes_on_when_its_link_is_cancelled() {
    run(async {
        let (mut host, mut client) = Host::start(None).await;
        let link = client.link(1, None);
        client.control(link, &format!("PLAN\n1\n1\n0\n{}", captured("update", &[])));
        timeout(Duration::from_secs(5), host.commit.begun.notified()).await.expect("no commit");
        client.on(FT_LINK_CANCEL, link, Vec::new());
        host.commit.may_end.notify_one();
        client.reply(link).await.unwrap();
        assert_eq!(host.transaction().await, (Some("commit"), Outcome::Ok));
    });
}
