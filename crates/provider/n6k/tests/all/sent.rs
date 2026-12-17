//! The plans a remote is sent, against `tests/fixtures/sent.txt`. `N6K_FUSION_RECORD=1` writes that file anew.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use n6k_fusion_core::database::Database;
use n6k_fusion_core::grants::{Governed, GrantSpec};
use n6k_fusion_crossing::frame::{FT_STREAM_DATA, decode};
use n6k_fusion_provider_n6k::{Dial, N6kDatabase, Remote, Wire};
use n6k_fusion_testing::client::{Client, Link};
use n6k_fusion_testing::memory::{Memory, batch, row};
use n6k_fusion_testing::plans::{captured, fixture};
use n6k_fusion_testing::{run, serving};
use serde_json::{Value as Json, json};
use tokio::sync::mpsc::unbounded_channel;

use crate::remote::Here;

const ALL: [&str; 4] = ["select", "insert", "update", "delete"];

/// Joined to as `Here`, and keeps what it is told on each control stream.
struct Overheard {
    here: Here,
    told: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl Dial for Overheard {
    async fn dial(&self) -> Result<Wire, String> {
        let Wire { send: on, receive } = self.here.dial().await?;
        let (send, mut sent) = unbounded_channel::<Vec<u8>>();
        let told = Arc::clone(&self.told);
        tokio::spawn(async move {
            while let Some(frame) = sent.recv().await {
                let (header, body) = decode(&frame).unwrap();
                if header.frame_type() == FT_STREAM_DATA && header.int("stream") == Some(0) {
                    assert_eq!(header.bool("fin"), Some(true));
                    told.lock().unwrap().push(String::from_utf8(body[4..].to_vec()).unwrap());
                }
                if on.send(frame).is_err() {
                    return;
                }
            }
        });
        Ok(Wire { send, receive })
    }
}

/// The remote here refuses some writes, once it has been sent them.
async fn statement(client: &mut Client, link: Link, plan: &Json) -> Result<(), String> {
    if plan.to_string().contains("crossing.Seam") {
        client.insert(link, "", &batch(&[row(9, "n", 1.5, "x")])).await
    } else {
        client.run(link, plan).await.map(drop)
    }
}

/// What the remote is told as `plans` run in one transaction, with every verb granted for the rows `filter` keeps.
async fn told(filter: Option<&str>, plans: &[Json]) -> Vec<String> {
    let memory = Memory::new(&[row(1, "a", 1.0, "x"), row(2, "b", 2.0, "y"), row(4, "d", 4.0, "x")]);
    let told = Arc::default();
    let here = Here(serving([("remote", Arc::new(memory) as _)]));
    let remote = Remote::new(Overheard { here, told: Arc::clone(&told) }, "");
    let database: Arc<dyn Database> = Arc::new(N6kDatabase::open(&remote, "remote").await.unwrap().0);
    let grants = ALL.map(|verb| GrantSpec::new("main", "items", verb, filter));
    let governed = Arc::new(Governed::new(database, grants.into()).unwrap());
    let mut client = Client::new(&serving([("db", governed as _)]), &["db"]).await;
    let link = client.link(1, None);
    for plan in plans {
        if statement(&mut client, link, plan).await.is_err() {
            break;
        }
    }
    told.lock().unwrap().clone()
}

/// A plan's frame as its lines, its JSON as a value.
fn read(frame: &str) -> (Vec<&str>, Json) {
    let mut lines: Vec<&str> = frame.splitn(5, '\n').collect();
    let plan = if lines.len() == 5 { serde_json::from_str(lines.pop().unwrap()).unwrap() } else { Json::Null };
    (lines, plan)
}

#[test]
fn what_a_remote_is_sent() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../tests/fixtures/sent.txt");
    let of_items = |name: &str| -> Json {
        serde_json::from_str(&fixture(name).to_string().replace("\"more\"", "\"items\"")).unwrap()
    };
    let returning = json!(["id", "name", "price", "cat"]);
    let types =
        json!(["i64", "string", "fp64", "string"].map(|k| json!({ k: { "nullability": "NULLABILITY_NULLABLE" } })));
    let returned = |verb: &str| captured(verb, &[("returning", returning.clone()), ("returningTypes", types.clone())]);
    let reads = ["scan", "project_filter", "agg", "cte", "in_like_case", "limit_sort", "window"].map(fixture);
    let writes = ["insert", "update", "delete", "merge_same", "update_from_same", "delete_using_same"].map(of_items);
    let all = run(async {
        let mut all = Vec::new();
        for filter in [None, Some("cat = 'x'")] {
            all.extend(told(filter, &reads).await);
            for plan in &writes {
                all.extend(told(filter, std::slice::from_ref(plan)).await);
            }
            for verb in ["update", "delete"] {
                all.extend(told(filter, &[returned(verb)]).await);
            }
        }
        all
    });
    let text = all.join("\n\u{1e}\n");
    if std::env::var_os("N6K_FUSION_RECORD").is_some() {
        std::fs::write(path, &text).unwrap();
    }
    let expected = std::fs::read_to_string(path).unwrap();
    let expected: Vec<&str> = expected.split("\n\u{1e}\n").collect();
    for (now, before) in all.iter().zip(&expected) {
        assert_eq!(read(now), read(before));
    }
    assert_eq!(all.len(), expected.len());
}
