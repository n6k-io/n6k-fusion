//! A remote that fails part way.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_core::database::{Commits, Database, TableInfo};
use n6k_fusion_core::transaction::Transaction;
use n6k_fusion_core::types::Type;
use n6k_fusion_core::write::{Output, Plan};
use n6k_fusion_crossing::frame::*;
use n6k_fusion_provider_n6k::{Dial, N6kDatabase, Remote, Wire};
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{Memory, batch, info, insert_into_items, items, row, scan_of_items};
use n6k_fusion_testing::plans::all_of;
use n6k_fusion_testing::{run, serving};
use rmpv::Value;
use tokio::sync::Notify;
use tokio::sync::mpsc::unbounded_channel;
use tokio::time::timeout;

use crate::remote::{Here, opened};

struct Began;

#[async_trait]
impl Transaction for Began {
    async fn commit(&self) -> Result<()> {
        Ok(())
    }
}

/// A read gives one row, and fails once told to.
struct FailsLater(Arc<Notify>);

#[async_trait]
impl Database for FailsLater {
    fn tables(&self) -> Vec<TableInfo> {
        vec![info("items", &items(), &["select", "insert"])]
    }

    fn can_run(&self, _: &LogicalPlan) -> bool {
        true
    }

    fn commits(&self) -> Commits {
        Commits::Transactions
    }

    async fn begin(&self, _: bool) -> Result<Arc<dyn Transaction>> {
        Ok(Arc::new(Began))
    }

    async fn execute(&self, _: Arc<dyn Transaction>, plan: Plan) -> Result<Output> {
        let Plan::Read(_) = plan else { return Ok(Output::Count(1)) };
        let fail = Arc::clone(&self.0);
        let failure = futures::stream::once(async move {
            fail.notified().await;
            Err(DataFusionError::Execution("the disk is gone".to_owned()))
        });
        let rows = futures::stream::iter([Ok(batch(&[row(1, "a", 1.0, "x")]))]).chain(failure);
        Ok(Output::Rows(Box::pin(RecordBatchStreamAdapter::new(items(), rows))))
    }

    fn has_function(&self, _: &str, _: &[Type]) -> bool {
        true
    }
}

async fn read(database: &N6kDatabase, transaction: &Arc<dyn Transaction>) -> Result<Output> {
    database.execute(Arc::clone(transaction), Plan::Read(scan_of_items())).await
}

/// A transaction that has written, and whose read then failed on the remote with no one to tell.
async fn failed_unheard() -> (Arc<N6kDatabase>, Arc<dyn Transaction>) {
    let fail = Arc::new(Notify::new());
    let database = opened(serving([("remote", Arc::new(FailsLater(Arc::clone(&fail))) as _)]), "remote").await;
    let transaction = database.begin(false).await.unwrap();
    database.execute(Arc::clone(&transaction), insert_into_items(&[row(2, "b", 2.0, "y")])).await.unwrap();
    let Output::Rows(mut rows) = read(&database, &transaction).await.unwrap() else { panic!("a count") };
    assert_eq!(rows.next().await.unwrap().unwrap().num_rows(), 1);
    drop(rows);
    fail.notify_one();
    (database, transaction)
}

#[test]
fn statement_after_an_unheard_failure_is_an_error() {
    run(async {
        let (database, transaction) = failed_unheard().await;
        let next = async {
            match read(&database, &transaction).await? {
                Output::Rows(rows) => rows.try_collect::<Vec<_>>().await,
                Output::Count(_) => panic!("a count"),
            }
        };
        let error = timeout(Duration::from_secs(5), next).await.expect("it hangs").unwrap_err().to_string();
        assert!(error.contains("the disk is gone"), "{error}");
    });
}

#[test]
fn commit_after_an_unheard_failure_is_an_error() {
    run(async {
        let (_database, transaction) = failed_unheard().await;
        let commit = timeout(Duration::from_secs(5), transaction.commit()).await.expect("it hangs");
        let error = commit.unwrap_err().to_string();
        assert!(error.contains("the disk is gone"), "{error}");
    });
}

/// Once `garbled`, it lists a table without a name.
struct Garbles {
    here: Here,
    garbled: Arc<AtomicBool>,
}

#[async_trait]
impl Dial for Garbles {
    async fn dial(&self) -> Result<Wire, String> {
        let Wire { send, receive: mut replies } = self.here.dial().await?;
        let (on, receive) = unbounded_channel();
        let garbled = Arc::clone(&self.garbled);
        tokio::spawn(async move {
            while let Some(Ok(frame)) = replies.recv().await {
                let (header, _) = decode(&frame).unwrap();
                let lists = header.frame_type() == FT_RESP_CHUNK && header.get("tables").is_some();
                let frame = if lists && garbled.load(Ordering::SeqCst) {
                    let (id, ns) = (header.int("id").unwrap(), header.int("ns").unwrap());
                    let tables = Value::Array(vec![map(vec![("schema", "main".into())])]);
                    let chunk =
                        vec![("t", FT_RESP_CHUNK.into()), ("id", id.into()), ("ns", ns.into()), ("tables", tables)];
                    encode(chunk, &[])
                } else {
                    frame
                };
                if on.send(Ok(frame)).is_err() {
                    return;
                }
            }
        });
        Ok(Wire { send, receive })
    }
}

#[test]
fn garbled_listing_is_not_a_catalog_that_is_gone() {
    run(async {
        let garbled = Arc::new(AtomicBool::new(false));
        let here = Here(serving([("remote", Arc::new(Memory::new(&[])) as _)]));
        let remote = Remote::new(Garbles { here, garbled: Arc::clone(&garbled) }, "");
        let database = N6kDatabase::open(&remote, "remote").await.unwrap();
        garbled.store(true, Ordering::SeqCst);
        let error = database.reopened().await.err().expect("it was taken to be gone");
        assert!(error.contains("a table without a name"), "{error}");
    });
}

#[test]
fn catalog_that_is_refused_keeps_its_tables() {
    run(async {
        let served = serving([("remote", Arc::new(Memory::new(&[])) as _)]);
        let database = opened(Arc::clone(&served), "remote").await;
        served.remove("remote").unwrap();
        let error = database.reopened().await.err().expect("it was taken to be gone");
        assert!(error.contains("no database named remote"), "{error}");

        let mut client = Client::new(&serving([("it", database as _)]), &["it"]).await;
        let error = client.alone(1, &all_of(&["main", "items"])).await.unwrap_err();
        assert!(error.contains("\"it\" is unavailable: its remote n6k server says: "), "{error}");
        let entry = served.add("remote", Vec::new()).unwrap();
        served.finish_opening("remote", &entry, Arc::new(Memory::new(&[])));
        assert!(client.alone(1, &all_of(&["main", "items"])).await.is_ok());
    });
}

/// Takes every write, and writes nothing.
struct WritesNothing;

#[async_trait]
impl Database for WritesNothing {
    fn tables(&self) -> Vec<TableInfo> {
        vec![info("items", &items(), &["select", "insert"])]
    }

    fn can_run(&self, _: &LogicalPlan) -> bool {
        true
    }

    fn commits(&self) -> Commits {
        Commits::Transactions
    }

    async fn begin(&self, _: bool) -> Result<Arc<dyn Transaction>> {
        Ok(Arc::new(Began))
    }

    async fn execute(&self, _: Arc<dyn Transaction>, _: Plan) -> Result<Output> {
        Ok(Output::Count(0))
    }

    fn has_function(&self, _: &str, _: &[Type]) -> bool {
        true
    }
}

/// What an INSERT returns is worked out here, so only the count tells that the remote wrote something else.
#[test]
fn insert_the_remote_writes_less_of_is_an_error() {
    run(async {
        let database = opened(serving([("remote", Arc::new(WritesNothing) as _)]), "remote").await;
        let transaction = database.begin(false).await.unwrap();
        let Plan::Write(mut write) = insert_into_items(&[row(2, "b", 2.0, "y")]) else { unreachable!() };
        (write.continues, write.returning) = (true, true);
        let error = database.execute(transaction, Plan::Write(write)).await.err().expect("it returned the row");
        assert!(error.to_string().contains("0 rows written of 1"), "{error}");
    });
}

/// Ends each link without an error where `at` is the frame to come.
struct EndsEarly {
    here: Here,
    at: fn(&Header) -> bool,
}

#[async_trait]
impl Dial for EndsEarly {
    async fn dial(&self) -> Result<Wire, String> {
        let Wire { send, receive: mut replies } = self.here.dial().await?;
        let (on, receive) = unbounded_channel();
        let at = self.at;
        tokio::spawn(async move {
            while let Some(Ok(frame)) = replies.recv().await {
                let (header, _) = decode(&frame).unwrap();
                let frame = if at(&header) {
                    let (ns, link) = (header.int("ns").unwrap(), header.int("link").unwrap());
                    encode(vec![("t", FT_LINK_END.into()), ("ns", ns.into()), ("link", link.into())], &[])
                } else {
                    frame
                };
                if on.send(Ok(frame)).is_err() {
                    return;
                }
            }
        });
        Ok(Wire { send, receive })
    }
}

async fn ends_early(at: fn(&Header) -> bool) -> N6kDatabase {
    let here = Here(serving([("remote", Arc::new(Memory::new(&[row(1, "a", 1.0, "x")])) as _)]));
    N6kDatabase::open(&Remote::new(EndsEarly { here, at }, ""), "remote").await.unwrap()
}

#[test]
fn rows_without_their_end_are_an_error() {
    run(async {
        let database = ends_early(|h| h.frame_type() == FT_STREAM_END && h.int("stream") != Some(0)).await;
        for single in [true, false] {
            let transaction = database.begin(single).await.unwrap();
            let Output::Rows(rows) = read(&database, &transaction).await.unwrap() else { panic!("a count") };
            let error = rows.try_collect::<Vec<_>>().await.unwrap_err().to_string();
            assert!(error.contains("before the end of its rows"), "{error}");
        }
    });
}

#[test]
fn commit_without_an_answer_is_an_error() {
    run(async {
        // The second `DONE`: the first is the statement's.
        static DONE: AtomicUsize = AtomicUsize::new(0);
        let database = ends_early(|h| {
            let control = h.frame_type() == FT_STREAM_DATA && h.int("stream") == Some(0);
            control && DONE.fetch_add(1, Ordering::SeqCst) == 1
        })
        .await;
        let transaction = database.begin(false).await.unwrap();
        database.execute(Arc::clone(&transaction), insert_into_items(&[row(2, "b", 2.0, "y")])).await.unwrap();
        let error = transaction.commit().await.unwrap_err().to_string();
        assert!(error.contains("before it was done"), "{error}");
    });
}
