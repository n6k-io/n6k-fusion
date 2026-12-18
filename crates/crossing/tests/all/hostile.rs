//! SECURITY.md: frames and plans no n6k client would send.

use async_trait::async_trait;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use n6k_fusion_core::context::Context;
use n6k_fusion_core::database::{Answer, RpcFunction};
use n6k_fusion_core::grants::{Governed, GrantSpec};
use n6k_fusion_crossing::frame::*;
use n6k_fusion_crossing::served::Served;
use n6k_fusion_testing::client::{CONTROL, Client, ROWS, ipc, payload};
use n6k_fusion_testing::memory::{Memory, Row, batch, row};
use n6k_fusion_testing::{plans, run, serving};
use rmpv::Value;
use serde_json::{Value as Json, json};

const ITEMS: &[&str] = &["db", "main", "items"];
const MB: usize = 1 << 20;

fn held() -> Vec<Row> {
    vec![row(1, "a", 1.5, "x")]
}

fn served() -> Arc<Served> {
    serving([("db", Arc::new(Memory::new(&held())))])
}

async fn still_serves(served: &Arc<Served>) {
    let rows = Client::new(served, &["db"]).await.alone(1, &plans::all_of(ITEMS)).await.unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
}

// A plan's keys may be spelled either way

#[test]
fn snake_case_table_is_checked() {
    run(async {
        let mut client = Client::new(&served(), &["db"]).await;
        let named =
            |table: &str| plans::query(plans::read(json!({ "named_table": { "names": ["db", "main", table] } })), 4);
        client.alone(1, &named("items")).await.unwrap();
        let error = client.alone(1, &named("nope")).await.unwrap_err();
        assert!(error.contains("n6k-fusion refuses"), "{error}");
    });
}

#[test]
fn snake_case_files_are_refused() {
    run(async {
        let mut client = Client::new(&served(), &["db"]).await;
        let files = json!({ "local_files": { "items": [{ "uri_file": "file:///etc/passwd", "parquet": {} }] } });
        let error = client.alone(1, &plans::query(plans::read(files), 4)).await.unwrap_err();
        assert!(error.contains("n6k-fusion refuses"), "{error}");
    });
}

async fn read_after_write(key: &str) {
    let mut client = Client::new(&served(), &["db"]).await;
    let link = client.link(1, None);
    client.insert(link, "", &batch(&[row(9, "n", 1.0, "x")])).await.unwrap();
    let read = plans::query(plans::read(json!({ key: { "names": ITEMS } })), 4);
    let error = client.run(link, &read).await.expect_err("a read that misses the transaction's own write");
    assert!(error.contains("does not support transactions"), "{error}");
}

#[test]
fn read_after_a_write_without_transactions_is_refused() {
    run(read_after_write("namedTable"));
}

#[test]
fn snake_case_read_after_a_write_without_transactions_is_refused() {
    run(read_after_write("named_table"));
}

// Numbers

async fn plan_of(streams: i64) {
    let served = served();
    let mut client = Client::new(&served, &["db"]).await;
    let link = client.link(1, None);
    client.control(link, &format!("PLAN\n1\n{streams}\n0\n{}", plans::all_of(ITEMS)));
    client.reply(link).await.expect_err("served");
    still_serves(&served).await;
}

#[test]
fn plan_of_no_streams_is_refused() {
    run(plan_of(0));
}

#[test]
fn plan_of_negative_streams_is_refused() {
    run(plan_of(-1));
}

#[test]
fn plan_of_many_streams_is_refused() {
    run(plan_of(1_000_000));
}

#[test]
fn huge_credit_is_harmless() {
    run(async {
        let mut client = Client::new(&served(), &["db"]).await;
        let link = client.link(1, None);
        client.run(link, &plans::all_of(ITEMS)).await.unwrap();
        client.on(FT_STREAM_CREDIT, link, vec![("stream", 1.into()), ("n", i64::MAX.into())]);
        client.still_answers().await;
    });
}

struct Waits;

#[async_trait]
impl RpcFunction for Waits {
    async fn call(&self, _: Vec<(String, Value)>) -> Result<(SchemaRef, Answer), String> {
        std::future::pending().await
    }
}

#[test]
fn advertised_request_limit_holds() {
    run(async {
        let database = Memory::new(&[]).with_rpc("slow", Arc::new(Waits));
        let mut client = Client::new(&serving([("db", Arc::new(database))]), &["db"]).await;
        for id in 1..=MAX_CONCURRENT_REQS + 1 {
            assert!(client.answered().is_none(), "request {} was refused", id - 1);
            let call = vec![("t", FT_REQ.into()), ("id", id.into()), ("op", OP_RPC_SCALAR.into()), ("ns", 1.into())];
            client.send([call, vec![("function", "slow".into())]].concat(), &[]);
        }
        let (header, _) = client.answered().expect("one request too many was taken");
        assert_eq!((header.frame_type(), header.int("id")), (FT_ERR, Some(MAX_CONCURRENT_REQS + 1)));
    });
}

#[test]
fn rows_past_credit_close_the_socket() {
    run(async {
        let served = served();
        let mut client = Client::new(&served, &["db"]).await;
        let link = client.link(1, None);
        let frame = encode(
            vec![
                ("t", FT_STREAM_DATA.into()),
                ("ns", 1.into()),
                ("link", link.1.into()),
                ("stream", ROWS.into()),
                ("fin", true.into()),
            ],
            &payload("0 0 0 0", &[]),
        );
        for _ in 0..DEFAULT_BATCH_CREDITS {
            client.raw(&frame).unwrap();
        }
        assert!(client.raw(&frame).is_err());
        still_serves(&served).await;
    });
}

#[test]
fn one_link_too_many_is_refused() {
    run(async {
        let mut client = Client::new(&served(), &["db"]).await;
        let links: Vec<_> = (0..MAX_LINKS).map(|_| client.link(1, None)).collect();
        assert!(client.answered().is_none());
        let refused = client.link(1, None);
        let error = client.run(refused, &plans::all_of(ITEMS)).await.unwrap_err();
        assert!(error.contains("64"), "{error}");
        for link in &links {
            client.run(*link, &plans::all_of(ITEMS)).await.unwrap();
        }
        client.end(links[0], "COMMIT").await.unwrap();
        client.on(FT_LINK_CLOSE, links[0], Vec::new());
        let next = client.link(1, None);
        client.run(next, &plans::all_of(ITEMS)).await.unwrap();
    });
}

/// 80 MB, in pieces as a client sends it.
#[test]
fn frame_of_wide_rows_is_taken() {
    run(async {
        let memory = Arc::new(Memory::new(&[]));
        let mut client = Client::new(&serving([("db", Arc::clone(&memory) as _)]), &["db"]).await;
        let wide = "w".repeat(40_000);
        let rows: Vec<Row> = (0..2048).map(|id| row(id, &wide, 1.0, "x")).collect();
        let link = client.link(1, None);
        client.control(link, &format!("PLAN\n0\n1\n0\n{}", plans::captured("insert", &[])));
        let body = payload("0 0 0 0", &ipc(&batch(&rows)));
        let pieces: Vec<&[u8]> = body.chunks(MB / 2).collect();
        for (i, piece) in pieces.iter().enumerate() {
            client.data(link, ROWS, i + 1 == pieces.len(), piece);
        }
        client.on(FT_STREAM_END, link, vec![("stream", ROWS.into())]);
        client.with_patience(60).reply(link).await.unwrap();
        client.end(link, "COMMIT").await.unwrap();
        assert_eq!(memory.stored().len(), 2048);
    });
}

// Memory

async fn never_ends(stream: i64) {
    let mut client = Client::new(&served(), &["db"]).await;
    let link = client.link(1, None);
    let piece = encode(
        vec![
            ("t", FT_STREAM_DATA.into()),
            ("ns", 1.into()),
            ("link", link.1.into()),
            ("stream", stream.into()),
            ("fin", false.into()),
        ],
        &vec![0; MB / 2],
    );
    let refused = (0..512).any(|_| client.raw(&piece).is_err() || client.answered().is_some());
    assert!(refused, "256 MB of one frame are held");
}

#[test]
fn control_frame_that_never_ends_is_refused() {
    run(never_ends(CONTROL));
}

#[test]
fn row_frame_that_never_ends_is_refused() {
    run(never_ends(ROWS));
}

// Junk

#[test]
fn junk_closes_only_its_own_socket() {
    let request = encode(vec![("t", FT_REQ.into()), ("id", 1.into()), ("op", OP_SCHEMA_LIST.into())], &[]);
    let junk: Vec<(&str, Vec<u8>)> = vec![
        ("empty", vec![]),
        ("not msgpack", vec![0xc1]),
        ("cut short", request[..request.len() - 3].to_vec()),
        ("not a map", vec![1]),
        ("no type", vec![0x80]),
        ("type is text", b"\x81\xa1t\xa1x".to_vec()),
        ("nested", vec![0x91; 1_000_000]),
        ("array of 4 billion", b"\xdd\xff\xff\xff\xff".to_vec()),
        ("map of 4 billion", b"\xdf\xff\xff\xff\xff".to_vec()),
        ("string of 4 GB", b"\x81\xa1t\xdb\xff\xff\xff\xff".to_vec()),
        ("unknown type", encode(vec![("t", 99.into())], &[])),
    ];
    run(async {
        let served = served();
        let mut other = Client::new(&served, &["db"]).await;
        for (what, frame) in junk {
            assert!(Client::silent(&served, Context::default()).raw(&frame).is_err(), "{what}, first");
            assert!(Client::new(&served, &[]).await.raw(&frame).is_err(), "{what}, after hello");
            other.still_answers().await;
        }
        still_serves(&served).await;
    });
}

fn depth(node: &Json) -> usize {
    1 + match node {
        Json::Object(map) => map.values().map(depth).max().unwrap_or(0),
        Json::Array(items) => items.iter().map(depth).max().unwrap_or(0),
        _ => 0,
    }
}

#[test]
fn deepest_plan_json_allows_is_survived() {
    let mut plan = plans::all_of(ITEMS);
    let mut relation = plans::table(ITEMS);
    loop {
        relation = plans::filter(relation, plans::literal("boolean", true));
        let deeper = plans::query(relation.clone(), 4);
        if depth(&deeper) > 127 {
            break;
        }
        plan = deeper;
    }
    run(async {
        let served = served();
        Client::new(&served, &["db"]).await.alone(1, &plan).await.unwrap();
        still_serves(&served).await;
    });
}

#[test]
fn bottomless_plan_is_an_error() {
    run(async {
        let served = served();
        let mut client = Client::new(&served, &["db"]).await;
        let link = client.link(1, None);
        client.control(link, &format!("PLAN\n1\n1\n0\n{{\"relations\":{}", "[".repeat(1_000_000)));
        client.reply(link).await.unwrap_err();
        still_serves(&served).await;
    });
}

#[test]
fn corrupt_arrow_gets_an_answer() {
    let whole = ipc(&batch(&held()));
    let mut broken: Vec<(String, Vec<u8>)> = vec![("not arrow".to_owned(), vec![0xff; 64])];
    broken.extend((1..whole.len()).step_by(16).map(|end| (format!("cut at {end}"), whole[..end].to_vec())));
    let mut seed = 0x2545_f491_4f6c_dd1d_u64;
    let mut random = |below: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % below as u64) as usize
    };
    for i in 0..300 {
        let mut changed = whole.clone();
        for _ in 0..=random(4) {
            let at = random(whole.len());
            changed[at] = random(256) as u8;
        }
        broken.push((format!("changed, {i}"), changed));
    }
    run(async {
        let served = served();
        let mut client = Client::new(&served, &["db"]).await;
        for (what, arrow) in broken {
            println!("{what}");
            let link = client.link(1, None);
            client.insert_with(link, &plans::captured("insert", &[]), &arrow);
            let reply = client.reply(link).await;
            // A changed byte may be one of a value's.
            assert!(reply.is_err() || what.starts_with("changed"), "{what} was taken");
            client.on(FT_LINK_CLOSE, link, Vec::new());
        }
        still_serves(&served).await;
    });
}

// Plans that write one table from another, and CTEs

fn extension(kind: &str, name: &str, mut body: Json, detail: Json) -> Json {
    body["detail"] = detail;
    body["detail"]["@type"] = format!("type.googleapis.com/crossing.{name}").into();
    json!({ kind: body })
}

fn cte_ref(cte: usize) -> Json {
    extension("extensionLeaf", "CteRef", json!({}), json!({ "cte": cte }))
}

fn with_cte(cte: usize, definition: Json, body: Json) -> Json {
    extension("extensionMulti", "MaterializedCte", json!({ "inputs": [definition, body] }), json!({ "cte": cte }))
}

/// `main.items` is granted, and `main.hidden` is not.
#[test]
fn source_of_a_write_cannot_be_an_ungranted_table() {
    run(async {
        let memory = Arc::new(Memory::new(&held()));
        let grants = ["select", "insert", "update", "delete"].map(|verb| GrantSpec::new("main", "items", verb, None));
        let governed = Governed::new(Arc::clone(&memory) as _, grants.into()).unwrap();
        let mut client = Client::new(&serving([("db", Arc::new(governed))]), &["db"]).await;
        for fixture in ["merge_same", "update_from_same", "delete_using_same"] {
            let plan = plans::fixture(fixture).to_string().replace("\"more\"", "\"hidden\"");
            let error = client.alone(1, &serde_json::from_str(&plan).unwrap()).await.unwrap_err();
            assert!(error.contains("n6k-fusion refuses") && error.contains("hidden"), "{fixture}: {error}");
        }
        let hidden = with_cte(0, plans::table(&["db", "main", "hidden"]), cte_ref(0));
        let error = client.alone(1, &plans::query(hidden, 4)).await.unwrap_err();
        assert!(error.contains("n6k-fusion refuses"), "{error}");
        assert_eq!(memory.stored(), held());
    });
}

/// Each reads the one before it twice: the last stands for 2^20 reads.
#[test]
fn ctes_that_double_are_refused() {
    run(async {
        let served = served();
        let twice = |cte| json!({ "set": { "op": "SET_OP_UNION_ALL", "inputs": [cte_ref(cte), cte_ref(cte)] } });
        let body = (1..21).rev().fold(cte_ref(20), |body, cte| with_cte(cte, twice(cte - 1), body));
        let plan = plans::query(with_cte(0, plans::table(ITEMS), body), 4);
        let error = Client::new(&served, &["db"]).await.alone(1, &plan).await.unwrap_err();
        assert!(error.contains("too large"), "{error}");
        still_serves(&served).await;
    });
}

#[test]
fn relations_nearly_as_deep_as_the_limit_are_read() {
    run(async {
        let served = served();
        let filters =
            (0..990).fold(plans::table(ITEMS), |input, _| plans::filter(input, plans::literal("boolean", true)));
        Client::new(&served, &["db"]).await.alone(1, &plans::query(filters, 4)).await.unwrap();
        still_serves(&served).await;
    });
}

/// Each is 20 filters on the one before it: no part of the text is deep, but the last stands for 1200.
#[test]
fn ctes_that_deepen_are_refused() {
    run(async {
        let served = served();
        let filters =
            |cte| (0..20).fold(cte_ref(cte), |input, _| plans::filter(input, plans::literal("boolean", true)));
        let body = (1..61).rev().fold(cte_ref(60), |body, cte| with_cte(cte, filters(cte - 1), body));
        let plan = plans::query(with_cte(0, plans::table(ITEMS), body), 4);
        let error = Client::new(&served, &["db"]).await.alone(1, &plan).await.unwrap_err();
        assert!(error.contains("too deep"), "{error}");
        still_serves(&served).await;
    });
}

#[test]
fn cte_read_outside_its_body_is_refused() {
    run(async {
        let plan = plans::query(cte_ref(0), 4);
        let error = Client::new(&served(), &["db"]).await.alone(1, &plan).await.unwrap_err();
        assert!(error.contains("outside its body"), "{error}");
    });
}

/// `main.items` has four columns, and a row id after them.
#[test]
fn column_that_is_not_there_is_an_error() {
    run(async {
        let served = served();
        for place in [5, 99] {
            let mut read = plans::table(ITEMS);
            read["read"]["projection"] = json!({ "select": { "structItems": [{ "field": place }] } });
            Client::new(&served, &["db"]).await.alone(1, &plans::query(read, 1)).await.unwrap_err();
        }
        still_serves(&served).await;
    });
}
