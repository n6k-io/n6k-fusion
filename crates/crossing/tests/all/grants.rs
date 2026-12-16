//! Which of a database's tables and RPCs its grants show, by name or all at once.

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use n6k_fusion_core::database::{Database, RpcFunction};
use n6k_fusion_core::grants::{Governed, GrantSpec};
use n6k_fusion_crossing::frame::*;
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{self, Memory, batch, row};
use n6k_fusion_testing::{run, serving};
use rmpv::Value;

struct Answers;

impl RpcFunction for Answers {
    fn call(&self, _: Vec<(String, Value)>) -> Result<(SchemaRef, Vec<RecordBatch>), String> {
        Ok((memory::items(), vec![batch(&[row(1, "a", 1.0, "x")])]))
    }
}

fn database() -> Arc<dyn Database> {
    Arc::new(Memory::new(&[]).with_rpc("one", Arc::new(Answers)).with_rpc("two", Arc::new(Answers)))
}

fn all(verb: &str, filter: Option<&str>) -> GrantSpec {
    GrantSpec::everything(verb, filter)
}

fn of(name: &str, verb: &str) -> GrantSpec {
    GrantSpec::new("main", name, verb, None)
}

fn nothing(name: &str) -> GrantSpec {
    GrantSpec::nothing("main", name)
}

/// `name: verbs` of each table, and the names of the RPCs.
fn shown(grants: Vec<GrantSpec>) -> (Vec<String>, Vec<String>) {
    let governed = Governed::new(database(), grants).unwrap();
    let tables = governed.tables().into_iter().map(|t| format!("{}: {}", t.name, t.verbs.join(" ")));
    (tables.collect(), governed.rpcs().into_iter().map(|(_, name, _)| name).collect())
}

fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(|n| (*n).to_owned()).collect()
}

#[test]
fn everything_is_what_has_no_entry_of_its_own() {
    let both = || vec![all("select", None), all("call", None)];
    let with = |more: Vec<GrantSpec>| shown([both(), more].concat());
    assert_eq!(shown(vec![]), (vec![], vec![]));
    assert_eq!(shown(vec![all("select", None)]), (names(&["hidden: select", "items: select"]), vec![]));
    assert_eq!(shown(vec![all("call", None)]), (vec![], names(&["one", "two"])));
    assert_eq!(with(vec![]), (names(&["hidden: select", "items: select"]), names(&["one", "two"])));
    assert_eq!(with(vec![nothing("hidden"), nothing("two")]), (names(&["items: select"]), names(&["one"])));
    assert_eq!(with(vec![of("items", "insert")]).0, names(&["hidden: select", "items: insert"]));
    assert_eq!(shown(vec![of("one", "call")]), (vec![], names(&["one"])));
}

#[test]
fn grants_that_do_not_fit_are_refused() {
    for (grant, why) in [
        (of("nope", "select"), "main.nope"),
        (nothing("nope"), "main.nope"),
        (of("items", "call"), "main.items"),
        (of("one", "select"), "main.one"),
        (GrantSpec::new("main", "one", "call", Some("1 = 1")), "call"),
        (of("items", "drop"), "drop"),
        (all("drop", None), "drop"),
        (all("select", Some("nope = 1")), "main.hidden"),
    ] {
        let error = Governed::new(database(), vec![grant]).err().expect(why);
        assert!(error.contains(why), "{why}: {error}");
    }
}

#[test]
fn those_that_do_not_fit_are_left_out() {
    let grants = vec![
        all("select", None),
        GrantSpec::new("main", "hidden", "select", Some("gone = 1")),
        of("nope", "select"),
    ];
    let (governed, problems) = Governed::of_those_that_fit(&database(), grants);
    assert_eq!(governed.tables().into_iter().map(|t| t.name).collect::<Vec<_>>(), ["items"]);
    let of: Vec<&str> = problems.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(of, ["main.hidden", "main.nope"]);
}

#[test]
fn rpc_that_is_not_granted_is_not_there() {
    run(async {
        let governed = Governed::new(database(), vec![of("one", "call")]).unwrap();
        let mut client = Client::new(&serving([("d", Arc::new(governed))]), &["d"]).await;
        let mut said = Vec::new();
        for (name, id) in [("one", 1), ("two", 2), ("nope", 3)] {
            let ask = vec![("t", FT_REQ.into()), ("id", id.into()), ("ns", 1.into()), ("op", OP_RPC_SCALAR.into())];
            client.send([ask, vec![("schema", "main".into()), ("function", name.into())]].concat(), &[]);
            let (answer, _) = client.recv().await;
            if name == "one" {
                assert_ne!(answer.frame_type(), FT_ERR);
                while client.recv().await.0.frame_type() != FT_RESP_END {}
                continue;
            }
            assert_eq!(answer.frame_type(), FT_ERR);
            said.push(answer.str("exception_message").unwrap().replace(name, "…"));
        }
        assert_eq!(said[0], said[1]);
    });
}
