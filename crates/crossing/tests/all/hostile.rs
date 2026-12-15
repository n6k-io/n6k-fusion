//! SECURITY.md: frames and plans no n6k client would send.

use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Mutex};

use datafusion::arrow::record_batch::RecordBatch;
use n6k_fusion_core::context::Context;
use n6k_fusion_core::database::RpcFunction;
use n6k_fusion_crossing::frame::*;
use n6k_fusion_crossing::served::Served;
use n6k_fusion_testing::client::{CONTROL, Client, ROWS, ipc};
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
        let named = |table: &str| plans::query(plans::read(json!({ "named_table": { "names": ["db", "main", table] } })), 4);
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

/// Returns once the test drops its end.
struct Waits(Mutex<Receiver<()>>);

impl RpcFunction for Waits {
    fn call(&self, _: Vec<(String, Value)>) -> Result<Vec<RecordBatch>, String> {
        let _ = self.0.lock().unwrap().recv();
        Ok(Vec::new())
    }
}

#[test]
fn advertised_request_limit_holds() {
    run(async {
        let (_release, waits) = channel();
        let database = Memory::new(&[]).with_rpc("slow", Arc::new(Waits(Mutex::new(waits))));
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
        let mut refused = 0;
        for (what, arrow) in broken {
            println!("{what}");
            let link = client.link(1, None);
            client.insert_with(link, &plans::captured("insert", &[]), &arrow);
            refused += usize::from(client.reply(link).await.is_err());
        }
        assert!(refused > 0);
        still_serves(&served).await;
    });
}
