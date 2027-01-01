//! How long a statement may be worked on.

use std::sync::Arc;
use std::time::Duration;

use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use futures::StreamExt;
use n6k_fusion_crossing::frame::*;
use n6k_fusion_protocol::provider::{Change, Commits, Error, Provider, Rows, Transaction, Written};
use n6k_fusion_protocol::substrait::proto::Plan;
use n6k_fusion_scan::{Answer, Expr, RpcFunction, ScannedRows, Source, SourceTable};
use n6k_fusion_serving::served::Served;
use n6k_fusion_testing::client::{Client, ROWS, ipc, payload};
use n6k_fusion_testing::memory::{Memory, batch, holding, info, items, open_to_all, row};
use n6k_fusion_testing::plans::{all_of, captured};
use n6k_fusion_testing::wrapped::Wrapped;
use n6k_fusion_testing::{assert_memory_released, run_paused, serving_by};
use rmpv::Value;
use tokio::time::sleep;

const LIMIT: Duration = Duration::from_secs(10);
const ITEMS: &[&str] = &["db", "main", "items"];
const MANY: i64 = 2 * DEFAULT_BATCH_CREDITS;

fn limited(database: Arc<dyn Provider>) -> Arc<Served> {
    serving_by(Served::default().with_query_time(Some(LIMIT)), [("db", database)])
}

/// `main.items`, and the function `main.f` of the same rows: one at a time, each after `.0`. What runs holds `.1`.
#[derive(Clone)]
struct Slow(Duration, Arc<()>);

impl Slow {
    fn rows(&self) -> impl futures::Stream<Item = arrow::array::RecordBatch> + Send + use<> {
        let Self(each, running) = self.clone();
        futures::stream::iter(0..MANY).then(move |id| {
            let running = Arc::clone(&running);
            async move {
                sleep(each).await;
                drop(running);
                batch(&[row(id, "a", 1.0, "x")])
            }
        })
    }
}

#[async_trait]
impl Source for Slow {
    fn tables(&self) -> Vec<SourceTable> {
        vec![info("items", &items(), &["select"])]
    }

    async fn scan(
        &self,
        _: &str,
        _: &str,
        columns: &[String],
        _: &[Expr],
        _: Option<&Expr>,
    ) -> Result<ScannedRows, Error> {
        let wanted: Vec<usize> = columns.iter().map(|c| items().index_of(c).unwrap()).collect();
        Ok(ScannedRows::Stream(self.rows().map(move |batch| Ok(batch.project(&wanted).unwrap())).boxed()))
    }
}

#[async_trait]
impl RpcFunction for Slow {
    async fn call(&self, _: Vec<(String, Value)>) -> Result<(SchemaRef, Answer), String> {
        Ok((items(), self.rows().map(|batch| Ok(vec![batch])).boxed()))
    }
}

/// How a call of `main.f` ends.
async fn called(client: &mut Client) -> Result<(), (String, String)> {
    let call = [("t", FT_REQ), ("id", 5), ("op", OP_RPC_SCALAR), ("ns", 1)].map(|(key, value)| (key, value.into()));
    client.send([call.to_vec(), vec![("function", "f".into())]].concat(), &[]);
    loop {
        let (header, _) = client.recv().await;
        match header.frame_type() {
            FT_RESP_END => return Ok(()),
            FT_ERR => {
                let said = |key| header.str(key).unwrap().to_owned();
                return Err((said("exception_type"), said("exception_message")));
            }
            FT_RESP_CHUNK => {
                let credit = [("t", FT_CREDIT), ("id", 5), ("n", 1), ("ns", 1)];
                client.send(credit.map(|(key, value)| (key, value.into())).to_vec(), &[]);
            }
            _ => {}
        }
    }
}

#[test]
fn what_takes_too_long_is_stopped() {
    run_paused(async {
        let running = Arc::new(());
        let slow = Slow(LIMIT / 4, Arc::clone(&running));
        let served = limited(open_to_all(slow.clone()));
        let mut client = Client::new(&served, &["db"]).await;
        let error = client.alone(1, &all_of(ITEMS)).await.unwrap_err();
        assert!(error.contains("longer than the 10s"), "{error}");
        let link = client.link(1, None);
        let error = client.run(link, &all_of(ITEMS)).await.unwrap_err();
        assert!(error.contains("longer than the 10s"), "{error}");
        drop(client);
        assert_memory_released(&served).await;
        drop(served);

        let served = limited(open_to_all(Memory::new(&[]).with_rpc("f", Arc::new(slow))));
        let mut client = Client::new(&served, &["db"]).await;
        let (exception, message) = called(&mut client).await.unwrap_err();
        assert!(exception == "IOException" && message.contains("longer than the 10s"), "{exception}: {message}");
        drop((client, served));
        sleep(LIMIT).await;
        assert_eq!(Arc::strong_count(&running), 1, "it goes on");
    });
}

/// Each row is worked on for so long that all would take nearly the limit.
#[test]
fn waiting_for_the_client_does_not_count() {
    run_paused(async {
        let slow = Slow(LIMIT / (MANY as u32 + 2), Arc::default());
        let served = limited(open_to_all(slow.clone()));
        let mut client = Client::new(&served, &["db"]).await;
        let link = client.link(1, None);
        client.control(link, &format!("PLAN\n1\n1\n0\n{}", all_of(ITEMS)));
        sleep(LIMIT * 3).await;
        let rows = client.reply(link).await.unwrap();
        assert_eq!(rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), MANY as usize);

        let served = limited(open_to_all(Memory::new(&[]).with_rpc("f", Arc::new(slow))));
        let mut client = Client::new(&served, &["db"]).await;
        called(&mut client).await.unwrap();

        let served = limited(holding(&[]));
        let mut client = Client::new(&served, &["db"]).await;
        let link = client.link(1, None);
        client.control(link, &format!("PLAN\n0\n1\n0\n{}", captured("insert", &[])));
        sleep(LIMIT * 3).await;
        client.data(link, ROWS, true, &payload("0 0 0 0", &ipc(&batch(&[row(1, "a", 1.0, "x")]))));
        client.on(FT_STREAM_END, link, vec![("stream", ROWS.into())]);
        client.reply(link).await.unwrap();
        client.end(link, "COMMIT").await.unwrap();
    });
}

struct SlowToCommit(Box<dyn Transaction>);

#[async_trait]
impl Transaction for SlowToCommit {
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
        sleep(LIMIT * 3).await;
        self.0.commit().await
    }

    async fn rollback(self: Box<Self>) {
        self.0.rollback().await
    }
}

#[test]
fn commit_is_not_stopped() {
    run_paused(async {
        let held = [row(1, "a", 1.0, "x")];
        let slow = Wrapped::provider(holding(&held), Commits::Transactions, |inner| Box::new(SlowToCommit(inner)));
        let mut client = Client::new(&limited(slow), &["db"]).await;
        client.alone(1, &captured("update", &[])).await.unwrap();
        let link = client.link(1, None);
        client.run(link, &captured("update", &[])).await.unwrap();
        client.end(link, "COMMIT").await.unwrap();
    });
}
