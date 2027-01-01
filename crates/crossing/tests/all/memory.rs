//! SECURITY.md: no unbounded memory.

use futures::FutureExt;
use std::sync::{Arc, OnceLock};

use arrow::array::RecordBatch;
use arrow::ipc::writer::StreamWriter;
use async_trait::async_trait;
use n6k_fusion_common::memory::ServerMemory;
use n6k_fusion_crossing::frame::{FT_LINK_CLOSE, FT_STREAM_CREDIT};
use n6k_fusion_protocol::provider::{Error, Provider};
use n6k_fusion_scan::{Expr, Scanned, ScannedRows, Source, SourceTable};
use n6k_fusion_serving::served::Served;
use n6k_fusion_testing::client::{self, Client};
use n6k_fusion_testing::memory::{Memory, Row, batch, everything, info, items, open_to_all, row};
use n6k_fusion_testing::plans::{self, Functions, WIDTH, captured, field, nullable_type};
use n6k_fusion_testing::{assert_memory_released, run_paused, serving_within};
use serde_json::{Value as Json, json};

const MB: usize = 1 << 20;
const BATCHES: i64 = 64;
const ROWS: i64 = 1024;

/// `main.items`, 64 MB of it, which the host holds for all clients.
#[derive(Default)]
struct Large(OnceLock<Vec<RecordBatch>>);

#[async_trait]
impl Source for Large {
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
        let made = |n: i64| batch(&(n * ROWS..(n + 1) * ROWS).map(wide).collect::<Vec<_>>());
        let all = self.0.get_or_init(|| (0..BATCHES).map(made).collect());
        let wanted: Vec<usize> = columns.iter().map(|c| items().index_of(c).unwrap()).collect();
        Ok(ScannedRows::Held {
            batches: all.iter().map(|batch| batch.project(&wanted).unwrap()).collect(),
            shared: true,
        })
    }
}

fn wide(id: i64) -> Row {
    row(id, &format!("{id:01024}"), 1.0, "x")
}

const ITEMS: &[&str] = &["db", "main", "items"];

/// Each client may use 16 MB.
fn large() -> Arc<Served> {
    serving_within(ServerMemory::new(1024 * MB, 16 * MB), [("db", open_to_all(Large::default()))])
}

async fn is_refused(plan: &Json) {
    let served = large();
    let mut client = Client::new(&served, &["db"]).await;
    let error = client.alone(1, plan).await.map(drop).unwrap_err();
    assert!(error.contains("16 MB") || error.contains("out of memory"), "{error}");
    assert_memory_released(&served).await;
    client.still_answers().await;
}

/// 64 MB pass through 16.
#[test]
fn read_larger_than_the_limit_is_served() {
    run_paused(async {
        let served = large();
        let mut client = Client::new(&served, &["db"]).await;
        let rows = client.alone(1, &plans::all_of(ITEMS)).await.unwrap();
        assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), (BATCHES * ROWS) as usize);
        assert_memory_released(&served).await;
    });
}

#[test]
fn sort_over_the_limit_is_refused() {
    let sorts = json!([{ "expr": field(1), "direction": "SORT_DIRECTION_DESC_NULLS_LAST" }]);
    run_paused(async move {
        is_refused(&plans::query(json!({ "sort": { "input": plans::table(ITEMS), "sorts": sorts } }), WIDTH)).await
    });
}

#[test]
fn join_over_the_limit_is_refused() {
    run_paused(async {
        let mut functions = Functions::default();
        let on = functions.call("equal", "bool", &[field(1), field(WIDTH + 1)]);
        let (left, right) = (plans::table(ITEMS), plans::table(ITEMS));
        let join = json!({ "join": { "left": left, "right": right, "expression": on, "type": "JOIN_TYPE_INNER" } });
        is_refused(&functions.declared_in(plans::query(join, 2 * WIDTH))).await;
    });
}

#[test]
fn aggregate_over_the_limit_is_refused() {
    run_paused(async {
        let mut functions = Functions::default();
        let count = plans::aggregate(plans::table(ITEMS), functions.declare("count"), "i64", field(0));
        let mut by_name = count;
        by_name["aggregate"]["groupingExpressions"] = json!([field(1)]);
        by_name["aggregate"]["groupings"] = json!([{ "expressionReferences": [0], "groupingExpressions": [field(1)] }]);
        is_refused(&functions.declared_in(plans::query(by_name, 2))).await;
    });
}

/// `max(name) OVER ()`
#[test]
fn window_over_the_limit_is_refused() {
    run_paused(async {
        let mut functions = Functions::default();
        let window = json!({ "windowFunction": {
            "functionReference": functions.declare("max"),
            "arguments": [{ "value": field(1) }],
            "boundsType": "BOUNDS_TYPE_ROWS",
            "lowerBound": { "unbounded": {} },
            "upperBound": { "unbounded": {} },
            "outputType": nullable_type("string"),
            "invocation": "AGGREGATION_INVOCATION_ALL",
        } });
        let rows = plans::select(plans::table(ITEMS), WIDTH, &[window]);
        is_refused(&functions.declared_in(plans::query(rows, 1))).await;
    });
}

#[test]
fn plan_that_takes_too_much_to_read_is_refused() {
    run_paused(async {
        let served = large();
        let mut client = Client::new(&served, &["db"]).await;
        let link = client.link(1, None);
        client.control(link, &format!("PLAN\n1\n1\n0\n{{\"relations\":[{}[]]}}", "[],".repeat(MB / 2)));
        let error = client.reply(link).await.unwrap_err();
        assert!(error.contains("16 MB"), "{error}");
        assert_memory_released(&served).await;
    });
}

/// Rows a source makes for one client are its to count: 32 MB of them do not fit in 16.
#[test]
fn rows_made_for_a_client_are_counted() {
    run_paused(async {
        let held: Vec<Row> = (0..32 * ROWS).map(wide).collect();
        let served = serving_within(ServerMemory::new(1024 * MB, 16 * MB), [("db", open_to_all(Memory::new(&held)))]);
        let mut client = Client::new(&served, &["db"]).await;
        let error = client.alone(1, &plans::all_of(ITEMS)).await.unwrap_err();
        assert!(error.contains("16 MB"), "{error}");
        assert_memory_released(&served).await;
    });
}

// Into a database that holds what it is given until COMMIT

/// `mb` of rows.
fn rows(mb: i64, from: i64) -> Vec<Row> {
    (from..from + mb * ROWS).map(wide).collect()
}

fn holding(server: usize, client: usize) -> (Arc<Memory>, Arc<Served>) {
    let memory = Arc::new(Memory::new(&[]));
    let provider = Arc::new(Scanned::new(Arc::clone(&memory) as _));
    assert_eq!(provider.set_grants(everything()).now_or_never().unwrap().unwrap(), []);
    (memory, serving_within(ServerMemory::new(server * MB, client * MB), [("db", provider as _)]))
}

#[test]
fn insert_over_the_limit_saves_nothing() {
    run_paused(async {
        let (memory, served) = holding(1024, 16);
        let mut client = Client::new(&served, &["db"]).await;
        let link = client.link(1, None);
        client.control(link, &format!("PLAN\n0\n1\n0\n{}", captured("insert", &[])));
        let mut writer = StreamWriter::try_new(Vec::new(), &items()).unwrap();
        let mut sent = 0;
        let error = loop {
            assert!(sent < 8, "32 MB were taken");
            writer.write(&batch(&rows(4, sent * 4 * ROWS))).unwrap();
            let arrow = std::mem::take(writer.get_mut());
            client.data(link, client::ROWS, true, &client::payload("0 0 0 0", &arrow));
            sent += 1;
            let (header, _) = client.recv().await;
            match header.str("exception_message") {
                Some(error) => break error.to_owned(),
                None => assert_eq!(header.frame_type(), FT_STREAM_CREDIT),
            }
        };
        assert!(error.contains("16 MB") && error.contains("fewer rows"), "{error}");
        assert_memory_released(&served).await;
        assert!(memory.stored().is_empty());
    });
}

#[test]
fn rows_held_for_commit_are_counted_until_the_transaction_ends() {
    run_paused(async {
        for end in ["COMMIT", "ROLLBACK", "disconnect"] {
            let (memory, served) = holding(1024, 64);
            let mut client = Client::new(&served, &["db"]).await;
            let link = client.link(1, None);
            client.insert(link, "", &batch(&rows(4, 0))).await.unwrap();
            assert!((4 * MB..12 * MB).contains(&served.memory.used()), "{} bytes", served.memory.used());
            if end == "disconnect" {
                drop(client);
            } else {
                client.end(link, end).await.unwrap();
                client.on(FT_LINK_CLOSE, link, Vec::new());
            }
            assert_memory_released(&served).await;
            assert_eq!(memory.stored().len(), if end == "COMMIT" { 4 * ROWS as usize } else { 0 });
        }
    });
}

/// Two clients of 16 MB share 20.
#[test]
fn clients_do_not_use_each_others_memory_but_share_the_servers() {
    run_paused(async {
        let (_, served) = holding(20, 16);
        let (mut ann, mut bob) = (Client::new(&served, &["db"]).await, Client::new(&served, &["db"]).await);
        let held = [ann.link(1, None), ann.link(1, None)];
        for link in held {
            ann.insert(link, "", &batch(&rows(5, 0))).await.unwrap();
        }
        let more = ann.link(1, None);
        let error = ann.insert(more, "", &batch(&rows(7, 0))).await.unwrap_err();
        assert!(error.contains("one client"), "{error}");

        let of_bob = bob.link(1, None);
        bob.insert(of_bob, "", &batch(&rows(5, 10_000))).await.unwrap();
        let more = bob.link(1, None);
        let error = bob.insert(more, "", &batch(&rows(5, 20_000))).await.unwrap_err();
        assert!(error.contains("together"), "{error}");

        ann.end(held[0], "ROLLBACK").await.unwrap();
        let again = bob.link(1, None);
        bob.insert(again, "", &batch(&rows(5, 20_000))).await.unwrap();
        bob.end(of_bob, "COMMIT").await.unwrap();
    });
}

/// Keeps how many cores each scan may use.
#[derive(Default)]
struct Cores(Arc<std::sync::Mutex<Vec<Option<usize>>>>);

#[async_trait]
impl Source for Cores {
    fn tables(&self) -> Vec<SourceTable> {
        vec![info("items", &items(), &["select"])]
    }

    async fn scan(&self, _: &str, _: &str, _: &[String], _: &[Expr], _: Option<&Expr>) -> Result<ScannedRows, Error> {
        let cores = n6k_fusion_common::context::current().unwrap().query_cores;
        self.0.lock().unwrap().push(cores.map(|cores| cores.get()));
        Ok(vec![batch(&[])].into())
    }
}

#[test]
fn each_server_gives_its_clients_their_cores() {
    run_paused(async {
        let cores = Cores::default();
        let seen = Arc::clone(&cores.0);
        let provider = open_to_all(cores);
        for query_cores in [Some(1), Some(3), None] {
            let served = Served::default().with_query_cores(query_cores.map(|cores: usize| cores.try_into().unwrap()));
            let served = n6k_fusion_testing::serving_by(served, [("db", Arc::clone(&provider))]);
            let mut client = Client::new(&served, &["db"]).await;
            client.alone(1, &plans::all_of(ITEMS)).await.unwrap();
        }
        assert_eq!(*seen.lock().unwrap(), [Some(1), Some(3), None]);
    });
}

/// Two servers, whose clients may each use 64 MB, share 24.
#[test]
fn servers_share_a_limit() {
    let mut functions = Functions::default();
    let mut grouped = plans::aggregate(plans::table(ITEMS), functions.declare("count"), "i64", field(0));
    grouped["aggregate"]["groupingExpressions"] = json!([field(1)]);
    grouped["aggregate"]["groupings"] = json!([{ "expressionReferences": [0], "groupingExpressions": [field(1)] }]);
    let sorts = json!([{ "expr": field(1), "direction": "SORT_DIRECTION_DESC_NULLS_LAST" }]);
    let sorted = plans::query(json!({ "sort": { "input": plans::table(ITEMS), "sorts": sorts } }), WIDTH);
    let grouped = functions.declared_in(plans::query(grouped, 2));
    run_paused(async move {
        let shared = Arc::new(ServerMemory::new(24 * MB, 64 * MB));
        let serving = |provider| {
            let memory = ServerMemory::new(usize::MAX, usize::MAX).sharing(Arc::clone(&shared));
            serving_within(memory, [("db", provider)])
        };
        let (holds, reads) = (serving(open_to_all(Memory::new(&[]))), serving(open_to_all(Large::default())));
        let (mut ann, mut bob) = (Client::new(&holds, &["db"]).await, Client::new(&reads, &["db"]).await);
        let link = ann.link(1, None);
        ann.insert(link, "", &batch(&rows(5, 0))).await.unwrap();
        let held = shared.used();
        assert!(held >= 5 * MB, "{held} bytes");
        for plan in [&grouped, &sorted] {
            let error = bob.alone(1, plan).await.map(drop).unwrap_err();
            assert!(error.contains("all servers may use together"), "{error}");
            assert_memory_released(&reads).await;
            assert_eq!(shared.used(), held);
        }
        ann.end(link, "ROLLBACK").await.unwrap();
        assert_memory_released(&holds).await;
        assert_eq!(shared.used(), 0);
    });
}

/// Takes a write's rows without holding them, and writes none.
struct Uncounted(Box<dyn n6k_fusion_protocol::provider::Transaction>);

#[async_trait]
impl n6k_fusion_protocol::provider::Transaction for Uncounted {
    async fn read(
        &mut self,
        plan: n6k_fusion_protocol::substrait::proto::Plan,
    ) -> Result<n6k_fusion_protocol::provider::Rows, Error> {
        self.0.read(plan).await
    }

    async fn write(
        &mut self,
        change: n6k_fusion_protocol::provider::Change,
    ) -> Result<n6k_fusion_protocol::provider::Written, Error> {
        use futures::TryStreamExt;
        let mut count = 0;
        if let Some(n6k_fusion_protocol::provider::Source::Rows(rows)) = change.source {
            let mut batches = rows.batches;
            while let Some(batch) = batches.try_next().await? {
                count += batch.num_rows() as u64;
            }
        }
        Ok(n6k_fusion_protocol::provider::Written::Count(count))
    }

    async fn call(
        &mut self,
        schema: &str,
        name: &str,
        args: Vec<(String, rmpv::Value)>,
    ) -> Result<n6k_fusion_protocol::provider::Rows, Error> {
        self.0.call(schema, name, args).await
    }

    async fn commit(self: Box<Self>) -> Result<(), Error> {
        self.0.commit().await
    }

    async fn rollback(self: Box<Self>) {
        self.0.rollback().await
    }
}

/// `main.items`, 32 MB of it, a batch at a time: it holds none.
struct Streams;

#[async_trait]
impl Source for Streams {
    fn tables(&self) -> Vec<SourceTable> {
        vec![info("items", &items(), &["select", "insert"])]
    }

    async fn scan(
        &self,
        _: &str,
        _: &str,
        columns: &[String],
        _: &[Expr],
        _: Option<&Expr>,
    ) -> Result<ScannedRows, Error> {
        use futures::StreamExt;
        let wanted: Vec<usize> = columns.iter().map(|c| items().index_of(c).unwrap()).collect();
        let made = move |n: i64| Ok(batch(&rows(1, n * ROWS)).project(&wanted).unwrap());
        Ok(ScannedRows::Stream(futures::stream::iter((0..32).map(made)).boxed()))
    }
}

/// Of a write whose rows are read of the provider it writes to, beside another: 32 MB of them do not fit in 16 while
/// the provider waits for them.
#[test]
fn rows_held_for_a_write_to_their_own_provider_are_counted() {
    run_paused(async {
        let held = Scanned::new(Arc::new(Streams));
        assert_eq!(held.set_grants(everything()).await.unwrap(), []);
        let uncounted = n6k_fusion_testing::wrapped::Wrapped::lacking(
            Arc::new(held),
            n6k_fusion_protocol::provider::Commits::Transactions,
            &[],
            |begun| Box::new(Uncounted(begun)),
        );
        let other = open_to_all(Memory::new(&[]));
        let served = serving_within(ServerMemory::new(1024 * MB, 16 * MB), [("db", uncounted), ("other", other)]);
        let mut client = Client::new(&served, &["db", "other"]).await;
        let link = client.link(1, None);
        let both = [plans::table(&["db", "main", "items"]), plans::table(&["other", "main", "items"])];
        let plan = plans::inserting(json!({ "set": { "inputs": both, "op": "SET_OP_UNION_ALL" } }));
        let error = client.run(link, &plan).await.unwrap_err();
        assert!(error.contains("16 MB"), "{error}");
        assert_memory_released(&served).await;
    });
}
