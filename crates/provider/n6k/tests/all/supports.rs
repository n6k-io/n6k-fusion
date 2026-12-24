//! What the client asks a remote it may call, as it opens.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use n6k_fusion_protocol::frame::{CAP_SUPPORTS, FT_OPEN_ACK, FT_REQ, OP_HAS_FUNCTION, OP_SUPPORTS, decode};
use n6k_fusion_protocol::provider::{GrantSpec, Provider, Supports};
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
        let Wire { send: on, receive: mut from } = self.here.dial().await?;
        let (send, mut sent) = unbounded_channel::<Vec<u8>>();
        let (to, receive) = unbounded_channel();
        let ops = Arc::clone(&self.ops);
        tokio::spawn(async move {
            while let Some(frame) = sent.recv().await {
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
    let ops = Arc::default();
    let here = Here(serving([("remote", holding(&[row(1, "a", 1.0, "x"), row(2, "bcd", 1.0, "x")]))]));
    let remote = Remote::new(Counted { here, older, ops: Arc::clone(&ops) }, "");
    let provider = N6kProvider::open(&remote, "remote").await.unwrap();
    assert_eq!(provider.set_grants(vec![GrantSpec::everything("select", None)]).await.unwrap(), []);
    (provider, ops)
}

/// The ops of the requests the client sends as it opens.
async fn asked(older: bool) -> Vec<i64> {
    let (_, ops) = joined(older).await;
    ops.lock().unwrap().clone()
}

#[test]
fn asks_once_what_it_may_call() {
    run(async {
        let ops = asked(false).await;
        assert_eq!(ops.iter().filter(|op| **op == OP_SUPPORTS).count(), 1);
        assert!(!ops.contains(&OP_HAS_FUNCTION));
    });
}

#[test]
fn asks_of_each_call_where_supports_is_not_offered() {
    run(async {
        let ops = asked(true).await;
        assert!(!ops.contains(&OP_SUPPORTS));
        assert!(ops.contains(&OP_HAS_FUNCTION));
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
            let supported = provider.supports(&asked);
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
