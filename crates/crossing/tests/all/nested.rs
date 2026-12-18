//! A database under grants, served under grants again: neither may show or change what the other does not.

use async_trait::async_trait;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::ScalarValue;
use n6k_fusion_core::context::Context;
use n6k_fusion_core::database::{Answer, Database, RpcFunction};
use n6k_fusion_core::grants::{Governed, GrantSpec};
use n6k_fusion_crossing::frame::*;
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{self, Memory, Row, batch, row, rows};
use n6k_fusion_testing::plans::{self, captured, literal};
use n6k_fusion_testing::{run, serving};
use rmpv::Value;
use serde_json::{Value as Json, json};

const VERBS: [&str; 4] = ["select", "insert", "update", "delete"];

/// What the contract grants, beneath grants of everything.
struct Beneath(Arc<Memory>);

impl Provider for Beneath {
    async fn make(rows: &[Row]) -> Self {
        Self(Arc::new(Memory::new(rows)))
    }

    fn database(&self) -> Arc<dyn Database> {
        Arc::clone(&self.0) as _
    }

    async fn stored(&self) -> Vec<Row> {
        self.0.stored()
    }

    fn governed(&self, grants: Vec<GrantSpec>) -> Arc<dyn Database> {
        let inner = Arc::new(Governed::new(self.database(), grants).unwrap());
        let everything = VERBS.map(|verb| GrantSpec::everything(verb, None));
        Arc::new(Governed::new(inner, everything.into()).unwrap())
    }
}

n6k_fusion_testing::provider_contract!(Beneath);

fn four() -> Vec<Row> {
    vec![row(1, "ann", 1.0, "x"), row(2, "bob", 2.0, "y"), row(3, "cy", 3.0, "x"), row(4, "dee", 10.0, "y")]
}

fn items(grants: &[(&str, Option<&str>)]) -> Vec<GrantSpec> {
    grants.iter().map(|(verb, filter)| GrantSpec::new("main", "items", verb, *filter)).collect()
}

fn nested(memory: &Arc<Memory>, inner: Vec<GrantSpec>, outer: Vec<GrantSpec>) -> Arc<dyn Database> {
    let inner = Governed::new(Arc::clone(memory) as _, inner).unwrap();
    Arc::new(Governed::new(Arc::new(inner), outer).unwrap())
}

async fn ids(client: &mut Client) -> Vec<i64> {
    let found = client.alone(1, &plans::all_of(&["d", "main", "items"])).await.unwrap();
    let mut ids: Vec<i64> = rows(&found).iter().map(|r| r.0).collect();
    ids.sort_unstable();
    ids
}

async fn committed(client: &mut Client, plan: &Json) -> Result<(), String> {
    let link = client.link(1, None);
    client.run(link, plan).await?;
    client.end(link, "COMMIT").await
}

async fn insert(client: &mut Client, new: Row) -> Result<(), String> {
    let link = client.link(1, None);
    client.insert(link, "", &batch(&[new])).await?;
    client.end(link, "COMMIT").await
}

#[test]
fn rows_both_show_are_read_and_changed() {
    run(async {
        let memory = Arc::new(Memory::new(&four()));
        let inner = items(&VERBS.map(|verb| (verb, Some("cat = 'x'"))));
        let outer = items(&VERBS.map(|verb| (verb, Some("id > 1"))));
        let mut client = Client::new(&serving([("d", nested(&memory, inner, outer))]), &["d"]).await;
        assert_eq!(ids(&mut client).await, [3]);
        committed(&mut client, &captured("update", &[("condition", Json::Null)])).await.unwrap();
        let changed = row(3, "cy", 4.0, "x");
        assert_eq!(memory.stored(), [four()[0].clone(), four()[1].clone(), changed, four()[3].clone()]);
        committed(&mut client, &captured("delete", &[("condition", Json::Null)])).await.unwrap();
        assert_eq!(memory.stored().iter().map(|r| r.0).collect::<Vec<_>>(), [1, 2, 4]);
    });
}

#[test]
fn new_rows_meet_both_checks() {
    run(async {
        let memory = Arc::new(Memory::new(&four()));
        let of = |check| items(&[("select", None), ("insert", Some(check)), ("update", Some(check))]);
        let database = nested(&memory, of("price > 0"), of("cat = 'x'"));
        let mut client = Client::new(&serving([("d", database)]), &["d"]).await;
        for refused in [row(5, "inner", -1.0, "x"), row(5, "outer", 1.0, "y")] {
            let error = insert(&mut client, refused).await.unwrap_err();
            assert!(error.contains("insert policy"), "{error}");
        }
        for (column, value) in [("price", literal("fp64", -1.0)), ("cat", literal("string", "y"))] {
            let to = [("condition", Json::Null), ("setColumns", json!([column])), ("values", json!([value]))];
            let error = committed(&mut client, &captured("update", &to)).await.unwrap_err();
            assert!(error.contains("update policy"), "{column}: {error}");
        }
        assert_eq!(memory.stored(), four());
        insert(&mut client, row(5, "both", 1.0, "x")).await.unwrap();
        assert_eq!(memory.stored().len(), 5);
    });
}

#[test]
fn verb_one_does_not_grant_is_refused() {
    run(async {
        for verb in ["insert", "update", "delete"] {
            let all = items(&VERBS.map(|v| (v, None)));
            let but: Vec<_> = VERBS.iter().filter(|v| **v != verb).map(|v| (*v, None)).collect();
            for (inner, outer) in [(all.clone(), items(&but)), (items(&but), all)] {
                let memory = Arc::new(Memory::new(&four()));
                let mut client = Client::new(&serving([("d", nested(&memory, inner, outer))]), &["d"]).await;
                let error = match verb {
                    "insert" => insert(&mut client, row(5, "no", 1.0, "x")).await,
                    _ => committed(&mut client, &captured(verb, &[])).await,
                };
                let error = error.unwrap_err();
                assert!(error.contains("does not take"), "{verb}: {error}");
                assert_eq!(memory.stored(), four(), "{verb}");
            }
        }
    });
}

#[test]
fn both_read_the_context() {
    run(async {
        let memory = Arc::new(Memory::new(&four()));
        let inner = items(&[("select", Some("cat = $cat"))]);
        let outer = items(&[("select", Some("name = $sub"))]);
        let served = serving([("d", nested(&memory, inner, outer))]);
        let being = |values: &[(&str, &str)]| -> Context {
            Arc::new(values.iter().map(|(name, value)| ((*name).to_owned(), ScalarValue::from(*value))).collect())
        };
        for (cat, expected) in [("x", vec![1]), ("y", vec![])] {
            let mut client = Client::with_context(&served, being(&[("sub", "ann"), ("cat", cat)]), &["d"]).await;
            assert_eq!(ids(&mut client).await, expected);
        }
        for (has, lacks) in [("sub", "cat"), ("cat", "sub")] {
            let mut client = Client::with_context(&served, being(&[(has, "ann")]), &[]).await;
            let refused = client.open(1, "d").await;
            assert_eq!(refused.frame_type(), FT_OPEN_ERR);
            assert_eq!(refused.str("exception_type"), Some("PermissionException"));
            let said = refused.str("exception_message").unwrap();
            assert!(said.contains(lacks), "{said}");
            assert!(!said.contains(" = $") && !said.contains("Error during planning"), "{said}");
        }
    });
}

#[test]
fn filter_on_the_inner_context_alone_is_bound() {
    run(async {
        let memory = Arc::new(Memory::new(&four()));
        let served =
            serving([("d", nested(&memory, items(&[("select", Some("name = $sub"))]), items(&[("select", None)])))]);
        let context: Context = Arc::new([("sub".to_owned(), ScalarValue::from("bob"))].into());
        let mut client = Client::with_context(&served, context, &["d"]).await;
        assert_eq!(ids(&mut client).await, [2]);
    });
}

struct Answers;

#[async_trait]
impl RpcFunction for Answers {
    async fn call(&self, _: Vec<(String, Value)>) -> Result<(SchemaRef, Answer), String> {
        memory::answer(vec![batch(&four())])
    }
}

#[test]
fn rpc_both_grant_is_there() {
    let memory = Memory::new(&[]).with_rpc("one", Arc::new(Answers)).with_rpc("two", Arc::new(Answers));
    let memory = Arc::new(memory.with_rpc("three", Arc::new(Answers)));
    let calls = |names: &[&str]| names.iter().map(|n| GrantSpec::new("main", n, "call", None)).collect();
    let database = nested(
        &memory,
        calls(&["one", "two"]),
        vec![GrantSpec::everything("call", None), GrantSpec::nothing("main", "two")],
    );
    assert_eq!(database.rpcs().into_iter().map(|(_, name, _)| name).collect::<Vec<_>>(), ["one"]);
}
