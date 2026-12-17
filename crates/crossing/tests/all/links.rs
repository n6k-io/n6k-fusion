//! A link that is closed, cancelled or spoken to while its transaction commits, or just after a statement.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::Result;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use n6k_fusion_core::context::Context;
use n6k_fusion_core::database::{Commits, Database, TableInfo};
use n6k_fusion_core::memory::ServerMemory;
use n6k_fusion_core::transaction::Transaction;
use n6k_fusion_core::types::Type;
use n6k_fusion_core::write::{Output, Plan};
use n6k_fusion_crossing::event::{Event, Events, Kind, Outcome};
use n6k_fusion_crossing::frame::*;
use n6k_fusion_crossing::served::Served;
use n6k_fusion_testing::client::{CONTROL, Client, Link, payload};
use n6k_fusion_testing::memory::{info, items};
use n6k_fusion_testing::plans::{all_of, captured};
use n6k_fusion_testing::{run, serving_by};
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
struct SlowToCommit(Arc<Commit>);

#[async_trait]
impl Transaction for SlowToCommit {
    async fn commit(&self) -> Result<()> {
        self.0.begun.notify_one();
        self.0.may_end.notified().await;
        assert!(!self.0.panics.load(Ordering::SeqCst), "a bug");
        self.0.ended.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl Database for SlowToCommit {
    fn tables(&self) -> Vec<TableInfo> {
        vec![info("items", &items(), &["select", "update"])]
    }

    fn can_run(&self, _: &LogicalPlan) -> bool {
        true
    }

    fn commits(&self) -> Commits {
        Commits::Transactions
    }

    async fn begin(&self, _: bool) -> Result<Arc<dyn Transaction>> {
        Ok(Arc::new(Self(Arc::clone(&self.0))))
    }

    async fn execute(&self, _: Arc<dyn Transaction>, plan: Plan) -> Result<Output> {
        let Plan::Read(plan) = plan else { return Ok(Output::Count(1)) };
        let schema = Arc::new(plan.schema().as_arrow().clone());
        let none = futures::stream::iter([Ok(RecordBatch::new_empty(Arc::clone(&schema)))]);
        Ok(Output::Rows(Box::pin(RecordBatchStreamAdapter::new(schema, none))))
    }

    fn has_function(&self, _: &str, _: &[Type]) -> bool {
        true
    }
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
        let served = serving_by(served, [("db", Arc::new(SlowToCommit(Arc::clone(&commit))) as _)]);
        let client = Client::with_context(&served, Context::default(), &["db"]).await;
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
    run(async {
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
    run(async {
        let (mut host, mut client) = Host::start(Some(Duration::from_millis(100))).await;
        let link = client.link(1, None);
        client.control(link, &format!("PLAN\n0\n1\n0\n{}", captured("insert", &[("table", "nope".into())])));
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
    run(async {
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
