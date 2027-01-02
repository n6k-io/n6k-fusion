//! The frames of a connection, one at a time.

use std::sync::Arc;
use std::time::Duration;

use arrow::datatypes::SchemaRef;
use arrow::ipc::convert::try_schema_from_ipc_buffer;
use async_trait::async_trait;
use futures::StreamExt;
use n6k_fusion_common::context::Context;
use n6k_fusion_common::memory::ServerMemory;
use n6k_fusion_crossing::frame::*;
use n6k_fusion_protocol::provider::{Error, RpcSignature};
use n6k_fusion_scan::{Answer, Expr, Rpc, RpcFunction, ScannedRows, Source, SourceTable};
use n6k_fusion_serving::event::{Events, Kind, Outcome};
use n6k_fusion_serving::served::Served;
use n6k_fusion_testing::client::{CONTROL, Client, ROWS, payload};
use n6k_fusion_testing::memory::{Memory, answer, batch, holding, info, items, open_to_all, row};
use n6k_fusion_testing::{HANGS, plans, run, run_paused, serving, serving_by, serving_within};
use rmpv::Value;
use tokio::sync::Notify;
use tokio::time::timeout;

async fn client() -> Client {
    Client::new(&serving([("db", holding(&[]))]), &["db"]).await
}

fn request(id: i64, op: i64) -> Vec<(&'static str, Value)> {
    vec![("t", FT_REQ.into()), ("id", id.into()), ("op", op.into()), ("ns", 1.into())]
}

async fn assert_ends(client: &mut Client, id: i64) {
    let (end, _) = client.recv().await;
    assert_eq!((end.frame_type(), end.int("id"), end.int("ns")), (FT_RESP_END, Some(id), Some(1)));
}

#[test]
fn catalog_requests() {
    run(async {
        let mut client = client().await;
        client.send(request(1, OP_SCHEMA_LIST), &[]);
        assert_eq!(client.recv().await.0.strings("schemas"), ["main"]);
        assert_ends(&mut client, 1).await;

        client.send([request(2, OP_TABLES_LIST), vec![("table_functions", true.into())]].concat(), &[]);
        let (listed, _) = client.recv().await;
        let table = &listed.get("tables").unwrap().as_array().unwrap()[1];
        assert_eq!((table["schema"].as_str(), table["name"].as_str()), (Some("main"), Some("items")));
        assert_eq!((&table["primary_keys"], table["row_ids"].as_bool()), (&strings(&["id"]), Some(true)));
        assert_eq!(listed.get("table_functions").unwrap().as_array().unwrap().len(), 0);
        assert_ends(&mut client, 2).await;

        let named = vec![("schema", "main".into()), ("table", "items".into())];
        client.send([request(3, OP_TABLE_SCHEMA), named].concat(), &[]);
        let (header, schema) = client.recv().await;
        assert_eq!(header.frame_type(), FT_RESP_SCHEMA);
        assert_eq!(try_schema_from_ipc_buffer(&schema).unwrap(), *items());
        assert_ends(&mut client, 3).await;
    });
}

struct Commented(Vec<Rpc>);

#[async_trait]
impl Source for Commented {
    fn tables(&self) -> Vec<SourceTable> {
        vec![SourceTable { comment: Some("a table".to_owned()), ..info("items", &items(), &["select"]) }]
    }

    fn rpcs(&self) -> Vec<Rpc> {
        self.0.clone()
    }

    async fn scan(&self, _: &str, _: &str, _: &[String], _: &[Expr], _: Option<&Expr>) -> Result<ScannedRows, Error> {
        unreachable!("it is only listed")
    }
}

#[async_trait]
impl RpcFunction for Commented {
    async fn call(&self, _: Vec<(String, Value)>) -> Result<(SchemaRef, Answer), String> {
        unreachable!("it is only listed")
    }
}

#[test]
fn comments_are_sent() {
    run(async {
        let signature = RpcSignature {
            schema: "main".to_owned(),
            name: "f".to_owned(),
            params: Vec::new(),
            comment: Some("an RPC".to_owned()),
        };
        let rpc = Rpc { signature, function: Arc::new(Commented(Vec::new())) };
        let mut client = Client::new(&serving([("db", open_to_all(Commented(vec![rpc])))]), &["db"]).await;
        client.send([request(1, OP_TABLES_LIST), vec![("table_functions", true.into())]].concat(), &[]);
        let (listed, _) = client.recv().await;
        for (list, comment) in [("tables", "a table"), ("functions", "an RPC"), ("table_functions", "an RPC")] {
            assert_eq!(listed.get(list).unwrap().as_array().unwrap()[0]["comment"].as_str(), Some(comment), "{list}");
        }
    });
}

#[test]
fn unknown_table_is_a_catalog_error() {
    run(async {
        let mut client = client().await;
        let named = vec![("schema", "main".into()), ("table", "nope".into())];
        client.send([request(1, OP_TABLE_SCHEMA), named].concat(), &[]);
        let (answer, _) = client.recv().await;
        assert_eq!((answer.frame_type(), answer.str("exception_type")), (FT_ERR, Some("CatalogException")));
    });
}

#[test]
fn first_frame_must_be_hello_of_this_version() {
    let hello = |version: i64| vec![("t", FT_HELLO.into()), ("protocol_version", version.into())];
    run(async {
        let served = serving([("db", holding(&[]))]);
        for first in [vec![("t", FT_OPEN.into()), ("ns", 1.into())], hello(PROTOCOL_VERSION + 1), hello(0)] {
            let mut client = Client::silent(&served, Context::default());
            assert!(client.raw(&encode(first, &[])).is_err());
            assert_eq!(client.recv().await.0.frame_type(), FT_HELLO_ERR);
        }
    });
}

#[test]
fn offers_only_the_capabilities_it_has() {
    run(async {
        let mut client = Client::silent(&serving([("db", holding(&[]))]), Context::default());
        let asked = |known: &[&str]| strings(&[known, &["jsonrpc"]].concat());
        let hello = vec![("t", FT_HELLO.into()), ("protocol_version", PROTOCOL_VERSION.into())];
        client.send([hello, vec![("capabilities", asked(&["crossing"]))]].concat(), &[]);
        assert_eq!(client.recv().await.0.strings("capabilities"), ["crossing"]);
        let known = ["catalog_plans", "has_function", "rpc_signatures", "supports"];
        let open = vec![("t", FT_OPEN.into()), ("ns", 1.into()), ("catalog", "db".into())];
        client.send([open, vec![("capabilities", asked(&known))]].concat(), &[]);
        assert_eq!(client.recv().await.0.strings("capabilities"), known);
    });
}

#[test]
fn has_function_answers() {
    let cases: [(&str, &[&str], bool); 29] = [
        ("*", &["DOUBLE", "DOUBLE"], true),
        // DuckDB's gives inf where fusion's raises an error.
        ("**", &["DOUBLE", "DOUBLE"], false),
        // DataFusion's alone: DuckDB has no such function.
        ("iszero", &["DOUBLE"], false),
        ("count_star", &[], true),
        ("sum", &["DOUBLE"], true),
        ("avg", &["DOUBLE"], true),
        ("MIN", &["VARCHAR"], true),
        ("~~", &["VARCHAR", "VARCHAR"], true),
        ("upper", &["VARCHAR"], true),
        ("!~~", &["VARCHAR", "VARCHAR"], false),
        // DuckDB's `/` on integers is float division; DataFusion's truncates.
        ("/", &["INTEGER", "INTEGER"], false),
        // Summed as DECIMAL(38,0), as DuckDB's HUGEINT: it never wraps.
        ("sum", &["BIGINT"], true),
        ("no_such_function", &[], false),
        ("count", &["TIMESTAMP_NS"], true),
        ("sum", &["UBIGINT"], false),
        ("count", &["STRUCT(a INTEGER)"], true),
        ("count", &["STRUCT(a VARIANT)"], false),
        // Of a column whose values are not read: its nulls are counted.
        ("count", &["n6k_unsupported"], true),
        ("date_trunc", &["VARCHAR", "TIMESTAMP"], true),
        ("Date_Trunc", &["VARCHAR", "DATE"], true),
        // DataFusion's answers a type that hangs on the part, which is not told here.
        ("date_part", &["VARCHAR", "DATE"], false),
        ("sqrt", &["DOUBLE"], true),
        ("median", &["DOUBLE"], true),
        ("sqrt", &["DATE", "DATE"], false),
        ("power", &["DOUBLE", "DOUBLE"], false),
        // DataFusion's gives bytes, and DuckDB's their digits.
        ("sha256", &["VARCHAR"], false),
        // DuckDB's alone, which its client works out itself.
        ("strftime", &["TIMESTAMP", "VARCHAR"], false),
        ("getenv", &["VARCHAR"], false),
        ("version", &[], false),
    ];
    run(async {
        let mut client = client().await;
        for (name, args, exists) in cases {
            client.send(
                [request(1, OP_HAS_FUNCTION), vec![("name", name.into()), ("args", strings(args))]].concat(),
                &[],
            );
            assert_eq!(client.recv().await.0.bool("exists"), Some(exists), "{name}");
        }
        client.send([request(1, OP_HAS_FUNCTION), vec![("name", "".into())]].concat(), &[]);
        assert_eq!(client.recv().await.0.str("exception_type"), Some("InvalidInputException"));
    });
}

fn answers(header: &Header, key: &str) -> Vec<bool> {
    let each = header.get(key).and_then(Value::as_array).unwrap_or_else(|| panic!("no {key}"));
    each.iter().map(|answer| answer.as_bool().unwrap()).collect()
}

#[test]
fn supports_answers_each_in_order() {
    let relations = ["read", "crossing.Granted", "window", "crossing.Seam", "join", "crossing.Slice"];
    let functions = ["add:i64_i64", "equal", "no_such_function", "like", "Upper", "is_not_null"];
    let types = ["DOUBLE", "NOT_A_TYPE", "n6k_unsupported", "STRUCT(a INTEGER)"];
    run(async {
        let mut client = client().await;
        let asked =
            vec![("relations", strings(&relations)), ("functions", strings(&functions)), ("types", strings(&types))];
        client.send([request(1, OP_SUPPORTS), asked].concat(), &[]);
        let (answer, _) = client.recv().await;
        assert_eq!((answer.frame_type(), answer.int("id")), (FT_RESP_END, Some(1)));
        assert_eq!(answers(&answer, "relations"), [true, true, false, false, true, true]);
        assert_eq!(answers(&answer, "functions"), [true, true, false, true, true, true]);
        assert_eq!(answers(&answer, "types"), [true, false, true, true]);

        client.send(request(2, OP_SUPPORTS), &[]);
        let (answer, _) = client.recv().await;
        for key in ["relations", "functions", "types"] {
            assert_eq!(answers(&answer, key), [false; 0], "{key}");
        }

        let not_text = Value::Array(vec!["add".into(), 1.into()]);
        client.send([request(3, OP_SUPPORTS), vec![("functions", not_text)]].concat(), &[]);
        assert_eq!(client.recv().await.0.str("exception_type"), Some("InvalidInputException"));
    });
}

/// Work that never ends, and tells when it has begun and when it is stopped.
#[derive(Clone, Default)]
struct Unending {
    begun: Arc<Notify>,
    stopped: Arc<Notify>,
}

struct TellsWhenDropped(Arc<Notify>);

impl Drop for TellsWhenDropped {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

impl Unending {
    async fn run<T>(&self) -> T {
        let _stopped = TellsWhenDropped(Arc::clone(&self.stopped));
        self.begun.notify_one();
        std::future::pending().await
    }

    async fn has_begun(&self) {
        timeout(HANGS, self.begun.notified()).await.expect("it does not begin");
    }

    async fn is_stopped(&self) {
        timeout(HANGS, self.stopped.notified()).await.expect("it goes on");
    }
}

#[test]
fn cancel_of_id_zero_closes_the_session_without_a_reply() {
    run(async {
        let mut client = client().await;
        client.send(vec![("t", FT_CANCEL.into()), ("id", 0.into()), ("ns", 1.into())], &[]);
        client.send(vec![("t", FT_CREDIT.into()), ("id", 1.into()), ("ns", 1.into()), ("n", 1.into())], &[]);
        assert!(client.answered().is_none());
        client.still_answers().await;
        client.send(request(1, OP_SCHEMA_LIST), &[]);
        assert!(client.recv().await.0.str("exception_message").unwrap().contains("not open"));
    });
}

#[test]
fn bad_plan_ends_only_its_link() {
    run(async {
        let mut client = client().await;
        let link = client.link(1, None);
        client.control(link, "PLAN\n1\n1\n0\n{not json");
        client.reply(link).await.unwrap_err();
        client.on(FT_LINK_CLOSE, link, Vec::new());
        client.still_answers().await;
    });
}

/// Polls: woken from a wait, it would be too late to come between `DONE` and the statement's end.
#[test]
fn commit_may_follow_done_at_once() {
    run(async {
        let mut client = client().await;
        for i in 0..300 {
            let link = client.link(1, None);
            client.control(link, &format!("PLAN\n0\n1\n0\n{}", plans::all_of(&["db", "main", "items"])));
            loop {
                let Some((header, _)) = client.answered() else {
                    std::hint::spin_loop();
                    continue;
                };
                assert_ne!(header.frame_type(), FT_LINK_END, "{:?}", header.str("exception_message"));
                if header.int("stream") == Some(CONTROL) {
                    break;
                }
            }
            client.end(link, "COMMIT").await.unwrap_or_else(|e| panic!("transaction {i}: {e}"));
        }
    });
}

/// Its table is never done being read.
struct Endless(Unending);

#[async_trait]
impl Source for Endless {
    fn tables(&self) -> Vec<SourceTable> {
        vec![info("items", &items(), &["select"])]
    }

    async fn scan(&self, _: &str, _: &str, _: &[String], _: &[Expr], _: Option<&Expr>) -> Result<ScannedRows, Error> {
        self.0.run().await
    }
}

#[test]
fn cancelled_link_interrupts_its_statement() {
    run(async {
        let work = Unending::default();
        let mut client = Client::new(&serving([("db", open_to_all(Endless(work.clone())))]), &["db"]).await;
        let link = client.link(1, None);
        client.control(link, &format!("PLAN\n1\n1\n0\n{}", plans::all_of(&["db", "main", "items"])));
        work.has_begun().await;
        client.on(FT_LINK_CANCEL, link, Vec::new());
        assert_eq!(client.recv().await.0.str("exception_type"), Some("INTERRUPT"));
        work.is_stopped().await;
    });
}

#[test]
fn end_of_an_empty_transaction_is_done() {
    run(async {
        let mut client = client().await;
        for verb in ["COMMIT", "ROLLBACK"] {
            let link = client.link(1, None);
            client.control(link, verb);
            let (header, body) = client.recv().await;
            assert_eq!((header.frame_type(), header.int("stream")), (FT_STREAM_DATA, Some(CONTROL)));
            assert_eq!((header.bool("fin"), body), (Some(true), payload("DONE", &[])));
            assert_eq!(client.recv().await.0.frame_type(), FT_STREAM_END);
            let (end, _) = client.recv().await;
            assert_eq!((end.frame_type(), end.str("exception_type")), (FT_LINK_END, None));
        }
    });
}

#[test]
fn frames_out_of_place_close_the_socket() {
    run(async {
        let unopened = vec![("t", FT_LINK_CLOSE.into()), ("ns", 1.into()), ("link", 9.into())];
        let from_a_server = vec![("t", FT_RESP_END.into()), ("id", 1.into()), ("ns", 1.into())];
        for frame in [unopened, from_a_server] {
            assert!(client().await.raw(&encode(frame, &[])).is_err());
        }
    });
}

/// The statement is sending its rows, or about to say `DONE`, when its link is cancelled.
#[test]
fn nothing_follows_the_end_of_a_link() {
    run(async {
        let mut client = client().await;
        for i in 0..300 {
            let link = client.link(1, None);
            client.control(link, &format!("PLAN\n0\n1\n0\n{}", plans::all_of(&["db", "main", "items"])));
            for _ in 0..i * 20 {
                std::hint::spin_loop();
            }
            client.on(FT_LINK_CANCEL, link, Vec::new());
            while client.recv().await.0.frame_type() != FT_LINK_END {}
            client.still_answers().await;
            assert!(client.answered().is_none(), "link {i}");
        }
    });
}

#[test]
fn cancel_of_nothing_closes_the_socket() {
    run(async {
        let cancel = encode(vec![("t", FT_CANCEL.into()), ("ns", 1.into())], &[]);
        assert!(client().await.raw(&cancel).unwrap_err().to_string().contains("no id"));
    });
}

#[test]
fn stream_that_ends_within_a_frame_is_an_error() {
    run(async {
        let mut client = client().await;
        let link = client.link(1, None);
        client.control(link, &format!("PLAN\n0\n1\n0\n{}", plans::captured("insert", &[])));
        client.data(link, ROWS, false, &[0; 10]);
        client.on(FT_STREAM_END, link, vec![("stream", ROWS.into())]);
        assert!(client.reply(link).await.unwrap_err().contains("within a frame"));
    });
}

#[test]
fn plan_frame_that_may_or_may_not_end_its_transaction_is_refused() {
    run(async {
        let mut client = client().await;
        let link = client.link(1, None);
        client.control(link, &format!("PLAN\n2\n1\n0\n{}", plans::all_of(&["db", "main", "items"])));
        assert!(client.reply(link).await.unwrap_err().contains("malformed PLAN frame"));
    });
}

struct Waits(Unending);

#[async_trait]
impl RpcFunction for Waits {
    async fn call(&self, _: Vec<(String, Value)>) -> Result<(SchemaRef, Answer), String> {
        self.0.run().await
    }
}

#[test]
fn cancelled_rpc_ends_cancelled() {
    run(async {
        let work = Unending::default();
        let database = Memory::new(&[]).with_rpc("slow", Arc::new(Waits(work.clone())));
        let mut client = Client::new(&serving([("db", open_to_all(database))]), &["db"]).await;
        client.send([request(5, OP_RPC_SCALAR), vec![("function", "slow".into())]].concat(), &[]);
        work.has_begun().await;
        client.send(vec![("t", FT_CANCEL.into()), ("id", 5.into()), ("ns", 1.into())], &[]);
        let (end, _) = client.recv().await;
        assert_eq!((end.frame_type(), end.int("id"), end.bool("cancelled")), (FT_RESP_END, Some(5), Some(true)));
        work.is_stopped().await;
    });
}

struct Panics;

#[async_trait]
impl RpcFunction for Panics {
    async fn call(&self, _: Vec<(String, Value)>) -> Result<(SchemaRef, Answer), String> {
        panic!("a bug")
    }
}

async fn with_rpc(function: impl RpcFunction + 'static) -> Client {
    let database = Memory::new(&[]).with_rpc("f", Arc::new(function));
    Client::new(&serving([("db", open_to_all(database))]), &["db"]).await
}

#[test]
fn rpc_that_panics_is_an_error() {
    run(async {
        let mut client = with_rpc(Panics).await;
        client.send([request(5, OP_RPC_SCALAR), vec![("function", "f".into())]].concat(), &[]);
        let (answer, _) = client.recv().await;
        assert_eq!((answer.frame_type(), answer.int("id")), (FT_ERR, Some(5)));
        assert!(answer.str("exception_message").unwrap().contains("failed on this call"));
    });
}

struct GivesRows;

#[async_trait]
impl RpcFunction for GivesRows {
    async fn call(&self, _: Vec<(String, Value)>) -> Result<(SchemaRef, Answer), String> {
        answer(vec![batch(&[row(1, "a", 1.0, "x")])])
    }
}

#[test]
fn rpc_over_a_limit_is_told_which() {
    run(async {
        for (shared, exception, whose) in
            [(1, "IOException", "all servers"), (1 << 20, "InvalidInputException", "one client")]
        {
            let shared = Arc::new(ServerMemory::new(shared, 1 << 20));
            let of_client = if whose == "one client" { 1 } else { 1 << 20 };
            let memory = ServerMemory::new(usize::MAX, of_client).sharing(shared);
            let database = open_to_all(Memory::new(&[]).with_rpc("f", Arc::new(GivesRows)));
            let mut client = Client::new(&serving_within(memory, [("db", database)]), &["db"]).await;
            client.send([request(5, OP_RPC_SCALAR), vec![("function", "f".into())]].concat(), &[]);
            let answer = loop {
                let (answer, _) = client.recv().await;
                if answer.frame_type() != FT_RESP_SCHEMA {
                    break answer;
                }
            };
            let message = answer.str("exception_message").unwrap();
            assert_eq!(answer.str("exception_type"), Some(exception), "{message}");
            assert!(message.contains(whose), "{message}");
        }
    });
}

/// One row at a time.
struct GivesMany;

#[async_trait]
impl RpcFunction for GivesMany {
    async fn call(&self, _: Vec<(String, Value)>) -> Result<(SchemaRef, Answer), String> {
        let many = (0..2 * DEFAULT_BATCH_CREDITS).map(|id| Ok(vec![batch(&[row(id, "a", 1.0, "x")])]));
        Ok((items(), futures::stream::iter(many).boxed()))
    }
}

#[test]
fn rpc_whose_client_takes_no_rows_is_ended() {
    const TIMEOUT: Duration = Duration::from_secs(10);
    run_paused(async {
        let (events, mut told) = Events::new();
        let database = open_to_all(Memory::new(&[]).with_rpc("f", Arc::new(GivesMany)));
        let served = serving_by(Served::within(ServerMemory::default(), Some(TIMEOUT), events), [("db", database)]);
        let mut client = Client::new(&served, &["db"]).await;
        for takes in [true, false] {
            client.send([request(5, OP_RPC_SCALAR), vec![("function", "f".into())]].concat(), &[]);
            let mut chunks = 0;
            let last = loop {
                let (answer, _) = client.recv().await;
                match answer.frame_type() {
                    FT_RESP_SCHEMA => {}
                    FT_RESP_CHUNK => {
                        chunks += 1;
                        if takes && chunks <= DEFAULT_BATCH_CREDITS {
                            tokio::time::sleep(TIMEOUT * 9 / 10).await;
                            let credit = [("t", FT_CREDIT.into()), ("id", 5.into()), ("n", 1.into()), ("ns", 1.into())];
                            client.send(credit.to_vec(), &[]);
                        }
                    }
                    _ => break answer,
                }
            };
            if takes {
                assert_eq!(last.frame_type(), FT_RESP_END, "{:?}", last.str("exception_message"));
                continue;
            }
            assert_eq!((last.frame_type(), chunks), (FT_ERR, DEFAULT_BATCH_CREDITS));
            assert!(last.str("exception_message").unwrap().contains("took no rows for 10s"));
        }
        let mut outcomes = Vec::new();
        while outcomes.len() < 2 {
            let event = told.recv().await.unwrap();
            outcomes.extend((event.kind == Kind::Request && event.verb == Some("call")).then_some(event.outcome));
        }
        assert_eq!(outcomes, [Outcome::Ok, Outcome::Idle]);
    });
}

#[test]
fn malformed_requests_are_refused() {
    let call =
        |field: (&'static str, Value)| [request(1, OP_RPC_SCALAR), vec![("function", "f".into()), field]].concat();
    let has = [request(1, OP_HAS_FUNCTION), vec![("name", "sum".into()), ("args", Value::Array(vec![1.into()]))]];
    run(async {
        for malformed in [call(("args", "a".into())), call(("named", "a".into())), has.concat()] {
            let mut client = with_rpc(Waits(Unending::default())).await;
            client.send(malformed, &[]);
            let (answer, _) = client.recv().await;
            assert_eq!(
                (answer.frame_type(), answer.str("exception_type")),
                (FT_ERR, Some("InvalidInputException")),
                "{:?}",
                answer.str("exception_message")
            );
        }
    });
}

#[test]
fn unknown_write_is_refused_as_such() {
    run(async {
        let error = client().await.alone(1, &plans::captured("insert", &[("verb", 7.into())])).await.unwrap_err();
        assert!(error.contains("7 is no verb"), "{error}");
    });
}
