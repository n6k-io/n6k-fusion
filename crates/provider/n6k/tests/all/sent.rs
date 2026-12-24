//! The plans a remote is sent.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use n6k_fusion_common::wire;
use n6k_fusion_common::wire::plan::{From, Slice, Work};
use n6k_fusion_protocol::frame::{FT_STREAM_DATA, decode};
use n6k_fusion_protocol::plan;
use n6k_fusion_protocol::provider::Provider;
use n6k_fusion_protocol::substrait::proto::{Plan, ReadRel};
use n6k_fusion_provider_n6k::{Dial, N6kProvider, Remote, Wire};
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{batch, everything, holding, row};
use n6k_fusion_testing::plans::{self, Functions, WIDTH, captured, field, fixture, literal, nullable_type};
use n6k_fusion_testing::{run, serving};
use serde_json::{Value as Json, json};
use tokio::sync::mpsc::unbounded_channel;

use crate::remote::Here;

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

/// The plans the remote is sent as `plan` runs, and how many rows come back.
async fn sent(plan: &Json) -> (Vec<Json>, usize) {
    let told = Arc::default();
    let held = [row(1, "apple", 1.0, "y"), row(2, "b", 2.0, "x"), row(4, "d", 4.0, "x")];
    let here = Here(serving([("remote", holding(&held))]));
    let remote = Remote::new(Overheard { here, told: Arc::clone(&told) }, "");
    let provider = N6kProvider::open(&remote, "remote").await.unwrap();
    assert_eq!(provider.set_grants(everything()).await.unwrap(), []);
    let mut client = Client::new(&serving([("db", Arc::new(provider) as _)]), &["db"]).await;
    let link = client.link(1, None);
    let rows = if plan.to_string().contains("crossing.Seam") {
        client.insert(link, "", &batch(&[row(9, "n", 1.5, "x")])).await.map(|()| Vec::new())
    } else {
        client.run(link, plan).await
    };
    let rows = rows.unwrap();
    let told = told.lock().unwrap();
    let plans = told.iter().map(|frame| serde_json::from_str(frame.splitn(5, '\n').nth(4).unwrap()).unwrap());
    (plans.collect(), rows.iter().map(|batch| batch.num_rows()).sum())
}

/// `plan` in process, its tables without their catalog.
fn read_as(plan: &Json) -> Plan {
    let mut slices = wire::plan::parse(&plan.to_string()).unwrap();
    assert_eq!(slices.len(), 1);
    let Work::Read(mut plan) = slices.remove(0).work else { panic!("a write") };
    plan::walk(&mut plan, unqualify).unwrap();
    *plan
}

fn unqualify(read: &mut ReadRel) {
    let names = plan::names(read);
    names.drain(..names.len() - 2);
}

/// `plan`, a write, as JSON that has its source's tables without their catalog.
fn written_as(plan: &Json) -> Json {
    let mut slices = wire::plan::parse(&plan.to_string()).unwrap();
    let Work::Write(mut written) = slices.remove(0).work else { panic!("a read") };
    written.write.catalog = None;
    if let Some(From::Relation(source)) = &mut written.source {
        plan::walk_relation(source, &written.declared, unqualify).unwrap();
    }
    let declared = written.declared.clone();
    wire::plan::said(vec![Slice { id: 0, work: Work::Write(written) }], declared).unwrap()
}

#[test]
fn remote_is_sent_the_clients_write_but_for_the_catalog() {
    run(async {
        for name in ["insert", "update", "delete", "update_from_same", "delete_using_same"] {
            let plan: Json = serde_json::from_str(&fixture(name).to_string().replace("\"more\"", "\"items\"")).unwrap();
            let (sent, _) = sent(&plan).await;
            assert_eq!(sent.len(), 1, "{name}");
            assert_eq!(written_as(&sent[0]), written_as(&plan), "{name}");
        }
    });
}

#[test]
fn returning_is_asked_of_the_remote() {
    let names = json!(["id", "name", "price", "cat"]);
    let types = ["i64", "string", "fp64", "string"].map(nullable_type);
    run(async {
        for (verb, rows) in [("update", 1), ("delete", 1)] {
            let plan = captured(verb, &[("returning", names.clone()), ("returningTypes", json!(types))]);
            let (sent, returned) = sent(&plan).await;
            assert_eq!((sent.len(), returned), (1, rows), "{verb}");
            assert!(sent[0].to_string().contains(&format!("\"returning\":{names}")), "{verb}: {}", sent[0]);
        }
    });
}

#[test]
fn remote_is_sent_the_clients_plan_but_for_the_catalog() {
    run(async {
        for name in ["scan", "project_filter", "agg", "cte", "in_like_case", "limit_sort", "window"] {
            let (sent, _) = sent(&fixture(name)).await;
            assert_eq!(sent.len(), 1, "{name}");
            assert_eq!(read_as(&sent[0]), read_as(&fixture(name)), "{name}");
            assert!(!sent[0].to_string().contains("\"db\""), "{name}: {}", sent[0]);
        }
    });
}

/// A `Granted` too, which whoever serves this may put over a read.
#[test]
fn granted_is_sent_as_it_is() {
    run(async {
        let mut functions = Functions::captured();
        let is_x = functions.call("equal", "bool", &[field(3), literal("string", "x")]);
        let granted = json!({ "extensionSingle": {
            "input": plans::table(&["main", "items"]),
            "detail": { "@type": "type.googleapis.com/crossing.Granted", "condition": is_x }
        } });
        let plan = functions.declared_in(plans::query(granted, WIDTH));
        let (sent, rows) = sent(&plan).await;
        assert_eq!((read_as(&sent[0]), rows), (read_as(&plan), 2));
    });
}

#[test]
fn like_states_its_escape() {
    run(async {
        let mut functions = Functions::default();
        let mut like = functions.call("like", "bool", &[field(1), literal("string", "a!%%")]);
        like["scalarFunction"]["options"] = json!([{ "name": "compat_escape", "preference": ["!"] }]);
        let plan = functions.declared_in(plans::query(plans::filter(plans::table(&["main", "items"]), like), WIDTH));
        let (sent, rows) = sent(&plan).await;
        assert!(sent[0].to_string().contains(r#"{"name":"compat_escape","preference":["!"]}"#), "{}", sent[0]);
        assert_eq!(rows, 0);
    });
}

/// Of rows the remote is sent, after a read on the same link: they are of the slice of the write that takes them.
#[test]
fn rows_are_sent_for_the_slice_that_reads_them() {
    run(async {
        let told: Arc<Mutex<Vec<String>>> = Arc::default();
        let here = Here(serving([("remote", holding(&[row(1, "a", 1.0, "x")]))]));
        let remote = Remote::new(Overheard { here, told: Arc::clone(&told) }, "");
        let provider = N6kProvider::open(&remote, "remote").await.unwrap();
        assert_eq!(provider.set_grants(everything()).await.unwrap(), []);
        let mut client = Client::new(&serving([("db", Arc::new(provider) as _)]), &["db"]).await;
        let link = client.link(1, None);
        client.run(link, &plans::all_of(&["main", "items"])).await.unwrap();
        client.insert(link, "", &batch(&[row(9, "n", 1.5, "x")])).await.unwrap();
        let told = told.lock().unwrap();
        let written: Json = serde_json::from_str(told.last().unwrap().splitn(5, '\n').nth(4).unwrap()).unwrap();
        let slice = written.pointer("/relations/0/root/input/extensionSingle/detail/id").cloned();
        let text = written.to_string();
        let seam = text.split("crossing.Seam").next().and_then(|before| before.rsplit("\"id\":").next());
        let seam = seam.and_then(|id| id.split(|c: char| !c.is_ascii_digit()).next()).unwrap_or_default();
        assert_eq!(slice.map(|id| id.to_string()), Some(seam.to_owned()), "{written}");
    });
}
