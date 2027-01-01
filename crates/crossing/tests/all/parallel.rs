//! How many queries run at once.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use futures::StreamExt;
use n6k_fusion_common::memory::ServerMemory;
use n6k_fusion_crossing::frame::*;
use n6k_fusion_protocol::provider::Error;
use n6k_fusion_scan::{Answer, Expr, Rpc, RpcFunction, ScannedRows, Source, SourceTable};
use n6k_fusion_serving::event::Events;
use n6k_fusion_serving::places::{Limit, Parallel};
use n6k_fusion_serving::served::Served;
use n6k_fusion_testing::client::{Client, Link};
use n6k_fusion_testing::memory::{Memory, batch, info, items, open_to_all, row};
use n6k_fusion_testing::plans::all_of;
use n6k_fusion_testing::{once_idle, run_paused, serving_by};
use rmpv::Value;
use tokio::sync::Semaphore;
use tokio::time::{Instant, sleep};

const ITEMS: &[&str] = &["db", "main", "items"];
const QUEUE: Duration = Duration::from_secs(10);
const IDLE: Duration = Duration::from_secs(1000);

/// What runs, which ends as `may_end` says.
struct Work {
    running: AtomicUsize,
    may_end: Semaphore,
}

impl Default for Work {
    fn default() -> Self {
        Self { running: AtomicUsize::new(0), may_end: Semaphore::new(0) }
    }
}

struct Running<'a>(&'a AtomicUsize);

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Work {
    async fn run(&self) {
        self.running.fetch_add(1, Ordering::SeqCst);
        let _running = Running(&self.running);
        self.may_end.acquire().await.unwrap().forget();
    }

    async fn is(&self, running: usize) {
        once_idle().await;
        assert_eq!(self.running.load(Ordering::SeqCst), running);
    }
}

/// `main.items` of one row, which takes `Work` to read and none to change, and `main.f()`, which takes it too.
struct Gated(Arc<Work>, Memory);

#[async_trait]
impl Source for Gated {
    fn tables(&self) -> Vec<SourceTable> {
        vec![info("items", &items(), &["select", "insert", "update"])]
    }

    async fn scan(
        &self,
        schema: &str,
        table: &str,
        columns: &[String],
        filters: &[Expr],
        visible: Option<&Expr>,
    ) -> Result<ScannedRows, Error> {
        self.0.run().await;
        self.1.scan(schema, table, columns, filters, visible).await
    }

    fn rpcs(&self) -> Vec<Rpc> {
        self.1.rpcs()
    }

    fn inserter(&self, schema: &str, table: &str) -> Option<Arc<dyn n6k_fusion_scan::Inserter>> {
        self.1.inserter(schema, table)
    }
}

struct GatedCall(Arc<Work>);

#[async_trait]
impl RpcFunction for GatedCall {
    async fn call(&self, _: Vec<(String, Value)>) -> Result<(SchemaRef, Answer), String> {
        self.0.run().await;
        Ok((items(), futures::stream::iter([Ok(vec![batch(&[row(1, "a", 1.0, "x")])])]).boxed()))
    }
}

/// `all` together, and `each` for each client.
fn limited(work: &Arc<Work>, all: Option<usize>, each: Option<usize>, queue_time: Duration) -> Arc<Served> {
    let some = |most: usize| NonZeroUsize::new(most).unwrap();
    let parallel = Parallel { of_servers: all.map(some).map(Limit::of_servers), of_client: each.map(some), queue_time };
    let served = Served::within(ServerMemory::default(), Some(IDLE), Events::default()).with_parallel(parallel);
    let memory = Memory::new(&[row(1, "a", 1.0, "x")]).with_rpc("f", Arc::new(GatedCall(Arc::clone(work))));
    serving_by(served, [("db", open_to_all(Gated(Arc::clone(work), memory)))])
}

async fn client(served: &Arc<Served>) -> Client {
    Client::new(served, &["db"]).await
}

/// A read that is all of its transaction.
fn read_alone(client: &mut Client, txn: Option<&str>) -> Link {
    let link = client.link(1, txn);
    client.control(link, &format!("PLAN\n1\n1\n0\n{}", all_of(ITEMS)));
    link
}

fn read_in(client: &mut Client, link: Link) {
    client.control(link, &format!("PLAN\n0\n1\n0\n{}", all_of(ITEMS)));
}

fn call(client: &mut Client, id: i64) {
    let call = [("t", FT_REQ), ("id", id), ("op", OP_RPC_SCALAR), ("ns", 1)].map(|(key, value)| (key, value.into()));
    client.send([call.to_vec(), vec![("function", "f".into())]].concat(), &[]);
}

/// How a call ends.
async fn called(client: &mut Client) -> Result<(), String> {
    loop {
        let (header, _) = client.recv().await;
        match header.frame_type() {
            FT_RESP_END => return Ok(()),
            FT_ERR => return Err(header.str("exception_message").unwrap().to_owned()),
            _ => {}
        }
    }
}

#[test]
fn next_waits_for_a_place() {
    run_paused(async {
        let work = Arc::<Work>::default();
        let served = limited(&work, Some(1), None, QUEUE);
        let (mut ann, mut bob, mut cat) = (client(&served).await, client(&served).await, client(&served).await);
        let first = read_alone(&mut ann, None);
        work.is(1).await;
        call(&mut bob, 5);
        once_idle().await;
        let third = read_alone(&mut cat, None);
        work.is(1).await;
        // First come, first served.
        work.may_end.add_permits(1);
        ann.reply(first).await.unwrap();
        work.is(1).await;
        work.may_end.add_permits(1);
        called(&mut bob).await.unwrap();
        work.is(1).await;
        work.may_end.add_permits(1);
        cat.reply(third).await.unwrap();
        work.is(0).await;
    });
}

#[test]
fn one_that_waits_too_long_fails_and_has_not_run() {
    run_paused(async {
        for (queue_time, all, whose) in
            [(QUEUE, Some(1), "all servers"), (QUEUE, None, "one connection"), (Duration::ZERO, Some(1), "all servers")]
        {
            let work = Arc::<Work>::default();
            let served = limited(&work, all, all.is_none().then_some(1), queue_time);
            let mut ann = client(&served).await;
            let first = read_alone(&mut ann, None);
            work.is(1).await;
            let (began, second) = (Instant::now(), ann.link(1, None));
            read_in(&mut ann, second);
            let error = ann.reply(second).await.unwrap_err();
            assert!(error.contains(whose) && error.contains("may run 1 at once"), "{error}");
            assert_eq!(began.elapsed().as_secs(), queue_time.as_secs());
            work.is(1).await;
            call(&mut ann, 5);
            assert!(called(&mut ann).await.unwrap_err().contains(whose));
            work.may_end.add_permits(2);
            ann.reply(first).await.unwrap();
            call(&mut ann, 6);
            called(&mut ann).await.unwrap();
        }
    });
}

#[test]
fn one_client_s_queue_holds_up_no_other() {
    run_paused(async {
        let work = Arc::<Work>::default();
        let served = limited(&work, Some(2), Some(1), QUEUE);
        let (mut ann, mut bob) = (client(&served).await, client(&served).await);
        let links = [(); 4].map(|()| read_alone(&mut ann, None));
        work.is(1).await;
        let of_bob = read_alone(&mut bob, None);
        work.is(2).await;
        work.may_end.add_permits(5);
        bob.reply(of_bob).await.unwrap();
        for link in links {
            ann.reply(link).await.unwrap();
        }
    });
}

#[test]
fn servers_share_places() {
    run_paused(async {
        let work = Arc::<Work>::default();
        let shared = Limit::of_servers(NonZeroUsize::MIN);
        let server = || {
            let parallel = Parallel { of_servers: Some(Arc::clone(&shared)), ..Parallel::default() };
            let database = open_to_all(Gated(Arc::clone(&work), Memory::new(&[])));
            serving_by(Served::default().with_parallel(parallel), [("db", database)])
        };
        let (mut ann, mut bob) = (client(&server()).await, client(&server()).await);
        let (first, second) = (read_alone(&mut ann, None), read_alone(&mut bob, None));
        work.is(1).await;
        work.may_end.add_permits(2);
        ann.reply(first).await.unwrap();
        bob.reply(second).await.unwrap();
    });
}

/// Whether it reads or writes, and however it ends.
#[test]
fn transaction_has_its_place_until_it_ends() {
    run_paused(async {
        for end in ["COMMIT", "ROLLBACK", "error", "cancel", "close", "disconnect", "idle"] {
            for writes in [false, true] {
                let work = Arc::<Work>::default();
                let served = limited(&work, Some(1), None, IDLE * 2);
                let (mut ann, mut bob) = (client(&served).await, client(&served).await);
                let link = ann.link(1, None);
                if writes {
                    let rows = batch(&[row(9, "b", 1.0, "x")]);
                    ann.insert(link, "db", &rows).await.unwrap();
                } else {
                    work.may_end.add_permits(1);
                    ann.run(link, &all_of(ITEMS)).await.unwrap();
                }
                let waits = read_alone(&mut bob, None);
                work.is(0).await;
                // Its next statement has one already. A table is written once, and then not read.
                if !writes {
                    read_in(&mut ann, link);
                    work.is(1).await;
                    work.may_end.add_permits(1);
                    ann.reply(link).await.unwrap();
                }
                work.is(0).await;
                match end {
                    "COMMIT" | "ROLLBACK" => ann.end(link, end).await.unwrap(),
                    "error" => drop(ann.run(link, &all_of(&["db", "main", "nope"])).await.unwrap_err()),
                    "cancel" => ann.on(FT_LINK_CANCEL, link, Vec::new()),
                    "close" => ann.on(FT_LINK_CLOSE, link, Vec::new()),
                    "disconnect" => drop(ann),
                    _ => sleep(IDLE * 11 / 10).await,
                }
                work.is(1).await;
                work.may_end.add_permits(1);
                bob.reply(waits).await.unwrap_or_else(|error| panic!("{end}: {error}"));
                work.is(0).await;
            }
        }
    });
}

#[test]
fn one_that_is_stopped_gives_its_place_to_the_next() {
    run_paused(async {
        let work = Arc::<Work>::default();
        let served = limited(&work, Some(1), None, QUEUE);
        let (mut ann, mut bob) = (client(&served).await, client(&served).await);
        call(&mut ann, 5);
        work.is(1).await;
        let waits = [read_alone(&mut bob, None), read_alone(&mut bob, None)];
        once_idle().await;
        // One that left the line is not called.
        bob.on(FT_LINK_CANCEL, waits[0], Vec::new());
        assert_eq!(bob.reply(waits[0]).await.unwrap_err(), "cancelled");
        ann.send(vec![("t", FT_CANCEL.into()), ("id", 5.into()), ("ns", 1.into())], &[]);
        work.is(1).await;
        work.may_end.add_permits(1);
        bob.reply(waits[1]).await.unwrap();
        work.is(0).await;
    });
}

#[test]
fn links_of_one_transaction_count_once() {
    run_paused(async {
        let work = Arc::<Work>::default();
        let served = limited(&work, Some(1), Some(1), QUEUE);
        let (mut ann, mut bob) = (client(&served).await, client(&served).await);
        for _ in 0..2 {
            read_alone(&mut ann, Some("a"));
        }
        work.is(2).await;
        let waits = read_alone(&mut bob, None);
        once_idle().await;
        // Those that start before the first ends have its place.
        let third = ann.link(1, Some("a"));
        read_in(&mut ann, third);
        work.is(3).await;
        work.may_end.add_permits(3);
        let mut ended = 0;
        while ended < 3 {
            ended += usize::from(ann.recv().await.0.frame_type() == FT_STREAM_END);
        }
        work.is(0).await;
        ann.on(FT_LINK_CANCEL, third, Vec::new());
        work.is(1).await;
        work.may_end.add_permits(1);
        bob.reply(waits).await.unwrap();
    });
}

#[test]
fn time_in_the_queue_is_not_query_time() {
    run_paused(async {
        let work = Arc::<Work>::default();
        let parallel =
            Parallel { of_servers: Some(Limit::of_servers(NonZeroUsize::MIN)), of_client: None, queue_time: QUEUE };
        let served = Served::default().with_parallel(parallel).with_query_time(Some(QUEUE / 2));
        let served = serving_by(served, [("db", open_to_all(Gated(Arc::clone(&work), Memory::new(&[]))))]);
        let (mut ann, mut bob) = (client(&served).await, client(&served).await);
        // A transaction that waits for its client, which does not count either.
        let link = ann.link(1, None);
        work.may_end.add_permits(1);
        ann.run(link, &all_of(ITEMS)).await.unwrap();
        let waits = read_alone(&mut bob, None);
        sleep(QUEUE * 8 / 10).await;
        ann.end(link, "ROLLBACK").await.unwrap();
        work.is(1).await;
        work.may_end.add_permits(1);
        bob.reply(waits).await.unwrap();
    });
}
