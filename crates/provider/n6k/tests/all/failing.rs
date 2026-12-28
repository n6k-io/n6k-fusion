//! A remote that fails part way.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_crossing::served::Served;
use n6k_fusion_protocol::frame::*;
use n6k_fusion_protocol::provider::{Change, Commits, Error, ErrorKind, Provider, Rows, Source, Transaction, Written};
use n6k_fusion_protocol::substrait::proto::Plan;
use n6k_fusion_provider_n6k::{Dial, N6kProvider, Remote, Wire};
use n6k_fusion_scan::{Answer, RpcFunction};
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{Memory, batch, everything, holding, items, open_to_all as open_all, row};
use n6k_fusion_testing::plans::{Functions, WIDTH, all_of, table};
use n6k_fusion_testing::suite::plan;
use n6k_fusion_testing::wrapped::Wrapped;
use n6k_fusion_testing::{run, serving};
use rmpv::Value;
use serde_json::json;
use tokio::sync::Notify;
use tokio::sync::mpsc::unbounded_channel;
use tokio::time::timeout;

use crate::remote::{Here, open_to_all};

fn all() -> Plan {
    plan(table(&["main", "items"]), WIDTH, &Functions::default())
}

/// A read gives one row, and fails once told to; a write writes `written` rows.
struct Began {
    fail: Arc<Notify>,
    written: u64,
}

fn failing_later(fail: &Arc<Notify>, written: u64) -> Arc<dyn Provider> {
    let fail = Arc::clone(fail);
    Wrapped::provider(holding(&[]), Commits::Transactions, move |_| {
        Box::new(Began { fail: Arc::clone(&fail), written })
    })
}

#[async_trait]
impl Transaction for Began {
    async fn read(&mut self, _: Plan) -> Result<Rows, Error> {
        let fail = Arc::clone(&self.fail);
        let failure = futures::stream::once(async move {
            fail.notified().await;
            Err(Error::invalid("the disk is gone"))
        });
        let rows = futures::stream::iter([Ok(batch(&[row(1, "a", 1.0, "x")]))]).chain(failure);
        Ok(Rows { schema: items(), batches: rows.boxed() })
    }

    async fn write(&mut self, change: Change) -> Result<Written, Error> {
        if let Some(Source::Rows(rows)) = change.source {
            rows.batches.try_collect::<Vec<_>>().await?;
        }
        Ok(Written::Count(self.written))
    }

    async fn call(&mut self, _: &str, _: &str, _: Vec<(String, Value)>) -> Result<Rows, Error> {
        Err(Error::invalid("there is none"))
    }

    async fn commit(self: Box<Self>) -> Result<(), Error> {
        Ok(())
    }

    async fn rollback(self: Box<Self>) {}
}

/// One row into `main.items`.
fn insert(continues: bool, more: bool) -> Change {
    let new = batch(&[row(2, "b", 2.0, "y")]);
    let columns = json!(["id", "name", "price", "cat"]);
    let write = json!({
        "verb": 1, "table": "items", "targetColumns": columns, "setColumns": columns, "sourceWidth": WIDTH
    });
    let source = Rows { schema: new.schema(), batches: futures::stream::iter([Ok(new)]).boxed() };
    let write = serde_json::from_value(write).unwrap();
    Change { write, declared: Vec::new(), source: Some(Source::Rows(source)), continues, more }
}

/// A client is told of the rows of each part before the last is sent, so they must all be written.
#[test]
fn statement_of_several_writes_is_one_there_and_writes_every_row() {
    run(async {
        for (written, is_whole) in [(1, true), (0, false)] {
            let failing = failing_later(&Arc::default(), written);
            let provider = open_to_all(serving([("remote", failing)]), "remote").await;
            let mut transaction = provider.begin(false).await.unwrap();
            assert!(matches!(transaction.write(insert(false, true)).await, Ok(Written::Count(1))));
            let last = transaction.write(insert(true, false)).await;
            assert_eq!(last.is_ok(), is_whole);
            if let Err(error) = last {
                assert!(error.message.contains("0 rows written of 2"), "{error}");
            }
        }
    });
}

/// A read that failed on the remote with no one to tell.
#[test]
fn statement_after_an_unheard_failure_is_an_error() {
    run(async {
        let fail = Arc::new(Notify::new());
        let provider = open_to_all(serving([("remote", failing_later(&fail, 1))]), "remote").await;
        let mut transaction = provider.begin(false).await.unwrap();
        let mut rows = transaction.read(all()).await.unwrap().batches;
        assert_eq!(rows.next().await.unwrap().unwrap().num_rows(), 1);
        drop(rows);
        fail.notify_one();
        let next = async {
            let rows = transaction.read(all()).await?;
            rows.batches.try_collect::<Vec<RecordBatch>>().await
        };
        let error = timeout(Duration::from_secs(5), next).await.expect("it hangs").unwrap_err();
        assert!(error.message.contains("the disk is gone"), "{error}");
    });
}

#[test]
fn commit_after_an_unheard_failure_is_an_error() {
    run(async {
        let fail = Arc::new(Notify::new());
        let provider = open_to_all(serving([("remote", failing_later(&fail, 1))]), "remote").await;
        let mut transaction = provider.begin(false).await.unwrap();
        transaction.write(insert(false, false)).await.unwrap();
        let mut rows = transaction.read(all()).await.unwrap().batches;
        rows.next().await.unwrap().unwrap();
        drop(rows);
        fail.notify_one();
        let commit = timeout(Duration::from_secs(5), transaction.commit()).await.expect("it hangs");
        assert!(commit.unwrap_err().message.contains("the disk is gone"));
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
        let here = Here(serving([("remote", holding(&[]))]));
        let remote = Remote::new(Garbles { here, garbled: Arc::clone(&garbled) }, "");
        N6kProvider::open(&remote, "remote").await.unwrap();
        garbled.store(true, Ordering::SeqCst);
        let error = N6kProvider::open(&remote, "remote").await.err().expect("it was taken to be gone");
        assert!(error.to_string().contains("a table without a name"), "{error}");
    });
}

#[test]
fn catalog_that_is_refused_keeps_its_tables() {
    run(async {
        let served = serving([("remote", holding(&[]))]);
        let provider = open_to_all(Arc::clone(&served), "remote").await;
        served.remove("remote").unwrap();
        let mut client = Client::new(&serving([("it", provider as _)]), &["it"]).await;
        let error = client.alone(1, &all_of(&["main", "items"])).await.unwrap_err();
        assert!(error.contains("\"it\" is unavailable: its remote n6k server says: "), "{error}");
        let entry = served.add("remote", Vec::new()).unwrap();
        served.finish_opening("remote", &entry, holding(&[]));
        assert!(client.alone(1, &all_of(&["main", "items"])).await.is_ok());
    });
}

/// Never says that its catalogs have changed.
struct KeepsQuiet(Here);

#[async_trait]
impl Dial for KeepsQuiet {
    async fn dial(&self) -> Result<Wire, String> {
        let Wire { send, receive: mut replies } = self.0.dial().await?;
        let (on, receive) = unbounded_channel();
        tokio::spawn(async move {
            while let Some(Ok(frame)) = replies.recv().await {
                let (header, _) = decode(&frame).unwrap();
                if header.int("op") == Some(OP_CATALOGS_CHANGED) {
                    continue;
                }
                if on.send(Ok(frame)).is_err() {
                    return;
                }
            }
        });
        Ok(Wire { send, receive })
    }
}

struct FailsToAnswer;

#[async_trait]
impl RpcFunction for FailsToAnswer {
    async fn call(&self, _: Vec<(String, Value)>) -> Result<(SchemaRef, Answer), String> {
        Err("the disk is gone".to_owned())
    }
}

async fn quiet() -> (Arc<Served>, N6kProvider) {
    let source = Memory::new(&[]).with_rpc("fails", Arc::new(FailsToAnswer));
    let served = serving([("remote", open_all(source))]);
    let dial = KeepsQuiet(Here(Arc::clone(&served)));
    let provider = N6kProvider::open(&Remote::new(dial, ""), "remote").await.unwrap();
    assert_eq!(provider.set_grants(everything()).await.unwrap(), []);
    (served, provider)
}

async fn read_fails(transaction: &mut dyn Transaction) -> Error {
    match transaction.read(all()).await {
        Ok(rows) => rows.batches.try_collect::<Vec<RecordBatch>>().await.unwrap_err(),
        Err(error) => error,
    }
}

#[test]
fn catalog_that_went_unheard_of_is_unavailable() {
    run(async {
        for what in ["read", "read on", "write", "call"] {
            let (served, provider) = quiet().await;
            let mut transaction = provider.begin(what == "read").await.unwrap();
            if what == "read on" {
                transaction.read(all()).await.unwrap().batches.try_collect::<Vec<RecordBatch>>().await.unwrap();
            }
            served.remove("remote").unwrap();
            let error = match what {
                "write" => transaction.write(insert(false, false)).await.err().unwrap(),
                "call" => transaction.call("main", "fails", Vec::new()).await.err().unwrap(),
                _ => read_fails(&mut *transaction).await,
            };
            assert_eq!(error.kind, ErrorKind::Down, "{what}: {error}");
            let told = "its remote n6k server says: this server has no database named remote";
            assert!(error.message.starts_with(told), "{what}: {error}");
            assert!(provider.outage().down().is_some(), "{what}");

            let entry = served.add("remote", Vec::new()).unwrap();
            served.finish_opening("remote", &entry, holding(&[]));
            let rows = provider.begin(true).await.unwrap().read(all()).await.unwrap().batches;
            rows.try_collect::<Vec<RecordBatch>>().await.unwrap();
            assert!(provider.outage().down().is_none(), "{what}");
        }
    });
}

#[test]
fn error_of_a_catalog_that_is_served_is_told_as_it_is() {
    run(async {
        let (_served, provider) = quiet().await;
        let mut transaction = provider.begin(false).await.unwrap();
        for _ in 0..2 {
            let error = transaction.call("main", "fails", Vec::new()).await.err().unwrap();
            assert!(error.message.contains("the disk is gone") && error.kind != ErrorKind::Down, "{error}");
        }
        assert!(provider.outage().down().is_none());
        transaction.read(all()).await.unwrap().batches.try_collect::<Vec<RecordBatch>>().await.unwrap();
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

async fn ends_early(at: fn(&Header) -> bool) -> N6kProvider {
    let here = Here(serving([("remote", holding(&[row(1, "a", 1.0, "x")]))]));
    let provider = N6kProvider::open(&Remote::new(EndsEarly { here, at }, ""), "remote").await.unwrap();
    provider.set_grants(everything()).await.unwrap();
    provider
}

#[test]
fn rows_without_their_end_are_an_error() {
    run(async {
        let provider = ends_early(|h| h.frame_type() == FT_STREAM_END && h.int("stream") != Some(0)).await;
        for single in [true, false] {
            let mut transaction = provider.begin(single).await.unwrap();
            let rows = transaction.read(all()).await.unwrap().batches;
            let error = rows.try_collect::<Vec<RecordBatch>>().await.unwrap_err().to_string();
            assert!(error.contains("before the end of its rows"), "{error}");
        }
    });
}

#[test]
fn commit_without_an_answer_is_an_error() {
    run(async {
        // The second `DONE`: the first is the statement's.
        static DONE: AtomicUsize = AtomicUsize::new(0);
        let provider = ends_early(|h| {
            let control = h.frame_type() == FT_STREAM_DATA && h.int("stream") == Some(0);
            control && DONE.fetch_add(1, Ordering::SeqCst) == 1
        })
        .await;
        let mut transaction = provider.begin(false).await.unwrap();
        transaction.write(insert(false, false)).await.unwrap();
        let error = transaction.commit().await.unwrap_err();
        assert!(error.message.contains("before it was done"), "{error}");
    });
}
