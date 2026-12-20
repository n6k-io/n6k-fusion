//! The plans a remote is sent.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use n6k_fusion_core::database::Database;
use n6k_fusion_core::grants::{Governed, GrantSpec};
use n6k_fusion_protocol::frame::{FT_STREAM_DATA, decode};
use n6k_fusion_provider_n6k::{Dial, N6kDatabase, Remote, Wire};
use n6k_fusion_testing::client::{Client, Link};
use n6k_fusion_testing::memory::{Memory, batch, row};
use n6k_fusion_testing::plans::{self, Functions, WIDTH, captured, field, fixture, literal, nullable_type};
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

/// The plans the remote is sent as `plan` runs, with every verb granted for the rows `filter` keeps.
async fn sent(filter: Option<&str>, plan: &Json) -> Vec<Json> {
    let memory = Memory::new(&[row(1, "a", 1.0, "y"), row(2, "b", 2.0, "x"), row(4, "d", 4.0, "x")]);
    let told = Arc::default();
    let here = Here(serving([("remote", Arc::new(memory) as _)]));
    let remote = Remote::new(Overheard { here, told: Arc::clone(&told) }, "");
    let database: Arc<dyn Database> = Arc::new(N6kDatabase::open(&remote, "remote").await.unwrap());
    let grants = ALL.map(|verb| GrantSpec::new("main", "items", verb, filter));
    let governed = Arc::new(Governed::new(database, grants.into()).unwrap());
    let mut client = Client::new(&serving([("db", governed as _)]), &["db"]).await;
    let link = client.link(1, None);
    let _ = statement(&mut client, link, plan).await;
    let told = told.lock().unwrap();
    told.iter().map(|frame| serde_json::from_str(frame.splitn(5, '\n').nth(4).unwrap()).unwrap()).collect()
}

const X: Option<&str> = Some("cat = 'x'");
const READS: [&str; 7] = ["scan", "project_filter", "agg", "cte", "in_like_case", "limit_sort", "window"];
const CHANGES: [&str; 5] = ["update", "delete", "merge_same", "update_from_same", "delete_using_same"];

/// A captured write, of `main.items` alone.
fn of_items(name: &str) -> Json {
    serde_json::from_str(&fixture(name).to_string().replace("\"more\"", "\"items\"")).unwrap()
}

const GRANTED: &str = "type.googleapis.com/crossing.Granted";

/// Each `read` in `node`, and the condition of the filter, or `Granted`, directly over it.
fn reads<'a>(node: &'a Json, over: Option<&'a Json>, found: &mut Vec<(&'a Json, Option<&'a Json>)>) {
    match node {
        Json::Object(of) => {
            for (key, value) in of {
                match key.as_str() {
                    "read" => found.push((value, over)),
                    "filter" => reads(&value["input"], Some(&value["condition"]), found),
                    "extensionSingle" if value["detail"]["@type"] == GRANTED => {
                        reads(&value["input"], Some(&value["detail"]["condition"]), found)
                    }
                    _ => reads(value, None, found),
                }
            }
        }
        Json::Array(of) => of.iter().for_each(|value| reads(value, None, found)),
        _ => {}
    }
}

/// The function `call` calls, and its arguments.
fn called<'a>(plan: &'a Json, call: &'a Json) -> (&'a str, Vec<&'a Json>) {
    let call = &call["scalarFunction"];
    let declared = plan["extensions"].as_array().unwrap().iter().map(|e| &e["extensionFunction"]);
    let function = declared.into_iter().find(|f| f["functionAnchor"] == call["functionReference"]).unwrap();
    let arguments = call["arguments"].as_array().unwrap().iter().map(|a| &a["value"]).collect();
    (function["name"].as_str().unwrap(), arguments)
}

fn column(expression: &Json) -> usize {
    let field = expression.pointer("/selection/directReference/structField/field").unwrap();
    field.as_u64().unwrap().try_into().unwrap()
}

/// Every read of `plan` is directly under `cat = 'x'`.
fn reads_only_x(plan: &Json) -> bool {
    let mut found = Vec::new();
    reads(plan, None, &mut found);
    !found.is_empty()
        && found.iter().all(|(read, over)| {
            let Some(over) = over else { return false };
            let (function, arguments) = called(plan, over);
            let of = &read["projection"]["select"]["structItems"][column(arguments[0])]["field"];
            let name = &read["baseSchema"]["names"][of.as_u64().unwrap() as usize];
            function == "equal" && name == "cat" && *arguments[1] == literal("string", "x")
        })
}

/// The change `plan` makes, if it makes one.
fn write(plan: &Json) -> Option<&Json> {
    let of = plan.pointer("/relations/0/root/input/extensionSingle/input")?.as_object()?.values().next()?;
    (of["detail"]["@type"] == "type.googleapis.com/crossing.Write").then_some(of)
}

#[test]
fn every_read_is_under_the_grants_filter() {
    run(async {
        for name in READS {
            let sent = sent(X, &fixture(name)).await;
            assert!(!sent.is_empty() && sent.iter().all(reads_only_x), "{name}: {sent:?}");
        }
    });
}

/// The remote is sent what may fail on a hidden row, under `Granted`, in place of running it here.
#[test]
fn read_that_may_fail_on_a_hidden_row_is_sent_under_granted() {
    run(async {
        let mut functions = Functions::captured();
        let overflows = functions.call("add", "i64", &[field(0), literal("i64", i64::MAX)]);
        let positive = functions.call("gt", "bool", &[overflows, literal("i64", 0)]);
        let plan =
            functions.declared_in(plans::query(plans::filter(plans::table(&["main", "items"]), positive), WIDTH));
        let sent = sent(X, &plan).await;
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert!(reads_only_x(&sent[0]), "{sent:?}");
        let text = sent[0].to_string();
        assert!(text.contains(GRANTED) && text.contains("\"add\""), "{text}");
    });
}

#[test]
fn read_of_every_row_is_not_filtered() {
    run(async {
        let sent = sent(None, &fixture("scan")).await;
        let mut found = Vec::new();
        reads(&sent[0], None, &mut found);
        assert!(sent.len() == 1 && found.len() == 1 && found[0].1.is_none(), "{sent:?}");
    });
}

#[test]
fn change_of_any_row_is_sent_whole() {
    run(async {
        for name in CHANGES {
            let sent = sent(None, &of_items(name)).await;
            assert!(sent.len() == 1 && write(&sent[0]).is_some(), "{name}: {sent:?}");
        }
    });
}

/// By the ids of rows read under the filter, and not by the client's condition.
#[test]
fn change_under_a_filter_is_of_rows_read_under_it() {
    run(async {
        for name in CHANGES {
            let sent = sent(X, &of_items(name)).await;
            let (last, before) = sent.split_last().unwrap();
            assert!(!before.is_empty() && before.iter().all(reads_only_x), "{name}: {before:?}");
            let detail = &write(last).unwrap_or_else(|| panic!("{name}: {last}"))["detail"];
            let (function, arguments) = called(last, &detail["condition"]);
            assert_eq!((function, detail["targetColumns"][column(arguments[0])].as_str()), ("equal", Some("rowid")));
            assert_eq!(column(arguments[1]), detail["targetColumns"].as_array().unwrap().len(), "{name}");
        }
    });
}

#[test]
fn returning_is_asked_of_the_remote() {
    let names = json!(["id", "name", "price", "cat"]);
    let types = ["i64", "string", "fp64", "string"].map(nullable_type);
    run(async {
        for verb in ["update", "delete"] {
            let plan = captured(verb, &[("returning", names.clone()), ("returningTypes", json!(types))]);
            let sent = sent(None, &plan).await;
            assert_eq!(sent.len(), 1, "{verb}");
            assert_eq!(write(&sent[0]).unwrap()["detail"]["returning"], names, "{verb}");
        }
    });
}

#[test]
fn like_with_a_backslash_states_its_escape() {
    run(async {
        let plan = fixture("in_like_case").to_string().replace(r#""c%""#, r#""%\\%""#);
        let sent = Json::Array(sent(None, &serde_json::from_str(&plan).unwrap()).await).to_string();
        assert!(sent.contains(r#"{"name":"compat_escape","preference":["\\"]}"#), "{sent}");
        assert!(sent.contains(r#""%\\\\%""#), "{sent}");
    });
}
