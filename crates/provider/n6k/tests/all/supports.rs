//! What the client asks a remote it may call, as it opens.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use n6k_fusion_protocol::frame::{CAP_SUPPORTS, FT_OPEN_ACK, FT_REQ, OP_HAS_FUNCTION, OP_SUPPORTS, decode};
use n6k_fusion_protocol::provider::{ErrorKind, GrantSpec, Provider, Supports};
use n6k_fusion_provider_n6k::{Dial, N6kProvider, Remote, Wire};
use n6k_fusion_testing::memory::{holding, row};
use n6k_fusion_testing::plans::{Functions, WIDTH, field, filter, literal, table};
use n6k_fusion_testing::suite::{plan, read};
use n6k_fusion_testing::{run, serving};
use rmpv::Value;
use tokio::sync::mpsc::unbounded_channel;

use crate::remote::Here;

/// Joined to as `Here`, and keeps the op of each request. `older` takes `supports` out of each `OPEN`'s answer.
struct Counted {
    here: Here,
    older: bool,
    ops: Arc<Mutex<Vec<i64>>>,
    gone: Arc<AtomicBool>,
}

fn without_supports(frame: Vec<u8>) -> Vec<u8> {
    let mut rest = frame.as_slice();
    let Value::Map(mut header) = rmpv::decode::read_value(&mut rest).unwrap() else { unreachable!("decoded") };
    for (key, value) in &mut header {
        if let (Some("capabilities"), Value::Array(capabilities)) = (key.as_str(), value) {
            capabilities.retain(|c| c.as_str() != Some(CAP_SUPPORTS));
        }
    }
    let mut out = Vec::new();
    rmpv::encode::write_value(&mut out, &Value::Map(header)).unwrap();
    out.extend_from_slice(rest);
    out
}

#[async_trait]
impl Dial for Counted {
    async fn dial(&self) -> Result<Wire, String> {
        if self.gone.load(Ordering::SeqCst) {
            return Err("it is gone".to_owned());
        }
        let Wire { send: on, receive: mut from } = self.here.dial().await?;
        let (send, mut sent) = unbounded_channel::<Vec<u8>>();
        let (to, receive) = unbounded_channel();
        let (ops, gone) = (Arc::clone(&self.ops), Arc::clone(&self.gone));
        tokio::spawn(async move {
            while let Some(frame) = sent.recv().await {
                if gone.load(Ordering::SeqCst) {
                    return;
                }
                let (header, _) = decode(&frame).unwrap();
                if header.frame_type() == FT_REQ {
                    ops.lock().unwrap().push(header.int("op").unwrap());
                }
                if on.send(frame).is_err() {
                    return;
                }
            }
        });
        let older = self.older;
        tokio::spawn(async move {
            while let Some(answer) = from.recv().await {
                let answer = answer.map(|frame| {
                    let is_ack = decode(&frame).unwrap().0.frame_type() == FT_OPEN_ACK;
                    if older && is_ack { without_supports(frame) } else { frame }
                });
                if to.send(answer).is_err() {
                    return;
                }
            }
        });
        Ok(Wire { send, receive })
    }
}

async fn joined(older: bool) -> (N6kProvider, Arc<Mutex<Vec<i64>>>) {
    joined_until(older, Arc::default()).await
}

/// And lost once it is `gone`.
async fn joined_until(older: bool, gone: Arc<AtomicBool>) -> (N6kProvider, Arc<Mutex<Vec<i64>>>) {
    let ops = Arc::default();
    let here = Here(serving([("remote", holding(&[row(1, "a", 1.0, "x"), row(2, "bcd", 1.0, "x")]))]));
    let remote = Remote::new(Counted { here, older, ops: Arc::clone(&ops), gone }, "");
    let provider = N6kProvider::open(&remote, "remote").await.unwrap();
    assert_eq!(provider.set_grants(vec![GrantSpec::everything("select", None)]).await.unwrap(), []);
    (provider, ops)
}

/// How often the client sends `SUPPORTS` and `HAS_FUNCTION`: as it opens, and as it is asked of `names`, twice.
async fn asked(older: bool, names: &[&str]) -> [(usize, usize); 2] {
    let (provider, ops) = joined(older).await;
    let count = || {
        let ops = std::mem::take(&mut *ops.lock().unwrap());
        let of = |wanted: i64| ops.iter().filter(|op| **op == wanted).count();
        (of(OP_SUPPORTS), of(OP_HAS_FUNCTION))
    };
    let opening = count();
    let functions = names.iter().map(|name| (*name).to_owned()).collect();
    let asked = Supports { functions, ..Supports::default() };
    let first = provider.supports(&asked).await;
    assert_eq!(provider.supports(&asked).await, first);
    [opening, count()]
}

#[test]
fn asks_once_of_what_a_plan_calls() {
    run(async {
        assert_eq!(asked(false, &["sqrt", "equal", "no_such_function"]).await, [(1, 0), (1, 0)]);
    });
}

#[test]
fn asks_of_each_call_where_supports_is_not_offered() {
    run(async {
        // As `length` and as `char_length`.
        assert_eq!(asked(true, &["character_length", "equal"]).await, [(0, 0), (0, 2)]);
    });
}

/// That it has no such function would hide why.
#[test]
fn remote_that_is_gone_is_said_to_be_so() {
    run(async {
        let gone = Arc::new(AtomicBool::new(false));
        let (provider, _) = joined_until(false, Arc::clone(&gone)).await;
        gone.store(true, Ordering::SeqCst);
        let mut functions = Functions::default();
        let is_one = functions.call("equal", "bool", &[field(0), literal("i64", "1")]);
        let asked = Supports { functions: vec!["equal".to_owned()], ..Supports::default() };
        assert_eq!(provider.supports(&asked).await.functions, [true]);
        let of = plan(filter(table(&["main", "items"]), is_one), WIDTH, &functions);
        assert_eq!(read(&provider, of).await.unwrap_err().kind, ErrorKind::Down);
    });
}

/// `sqrt`, which `functions` does not list.
#[test]
fn function_only_the_remote_knows_of_is_sent() {
    run(async {
        let (provider, _) = joined(false).await;
        let asked = Supports { functions: vec!["sqrt".to_owned(), "getenv".to_owned()], ..Supports::default() };
        assert_eq!(provider.supports(&asked).await.functions, [true, false]);
        let mut functions = Functions::default();
        let root = functions.call("sqrt", "fp64", &[field(2)]);
        let is_one = functions.call("equal", "bool", &[root, literal("fp64", 1.0)]);
        let of = plan(filter(table(&["main", "items"]), is_one), WIDTH, &functions);
        assert_eq!(read(&provider, of).await.unwrap(), [row(1, "a", 1.0, "x"), row(2, "bcd", 1.0, "x")]);
    });
}

/// `character_length`, which a remote that is asked by DuckDB's names has as `length`.
#[test]
fn both_are_sent_what_they_know_a_function_as() {
    run(async {
        for older in [false, true] {
            let (provider, _) = joined(older).await;
            let each = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
            let asked = Supports {
                relations: each(&["read", "crossing.Granted"]),
                functions: each(&["character_length", "equal", "row_number", "no_such_function"]),
                ..Supports::default()
            };
            let supported = provider.supports(&asked).await;
            assert_eq!(supported.relations, [true, !older]);
            assert_eq!(supported.functions, [true, true, true, false]);
            let mut functions = Functions::default();
            let length = functions.call("character_length", "i64", &[field(1)]);
            let is_three = functions.call("equal", "bool", &[length, literal("i64", 3)]);
            let long = plan(filter(table(&["main", "items"]), is_three), WIDTH, &functions);
            assert_eq!(read(&provider, long).await.unwrap(), [row(2, "bcd", 1.0, "x")], "older: {older}");
        }
    });
}
