//! The provider suite on a source held in memory, and what its grants show.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use futures::FutureExt;
use n6k_fusion_protocol::provider::{GrantSpec, Provider};
use n6k_fusion_scan::{Answer, RpcFunction, Scanned};
use n6k_fusion_testing::memory::{self, Memory, Row, batch, granted, row};
use n6k_fusion_testing::provider_suite;
use n6k_fusion_testing::suite::Makes;

struct InMemory;

impl Makes for InMemory {
    const ITEMS: &[&str] = &["main", "items"];

    async fn make(rows: &[Row], grants: Vec<GrantSpec>) -> Arc<dyn Provider> {
        granted(Memory::new(rows), grants)
    }
}

provider_suite!(InMemory);

fn all(verb: &str, filter: Option<&str>) -> GrantSpec {
    GrantSpec::everything(verb, filter)
}

fn of(name: &str, verb: &str) -> GrantSpec {
    GrantSpec::new("main", name, verb, None)
}

struct Answers;

#[async_trait]
impl RpcFunction for Answers {
    async fn call(&self, _: Vec<(String, rmpv::Value)>) -> Result<(SchemaRef, Answer), String> {
        memory::answer(vec![batch(&[row(1, "a", 1.0, "x")])])
    }
}

/// `one` and `two`.
fn with_rpcs() -> Memory {
    Memory::new(&[]).with_rpc("one", Arc::new(Answers)).with_rpc("two", Arc::new(Answers))
}

#[test]
fn rpc_that_is_not_granted_is_not_there() {
    n6k_fusion_testing::run(async {
        for (grants, there) in [
            (vec![], vec![]),
            (vec![all("select", None)], vec![]),
            (vec![all("call", None)], vec!["one", "two"]),
            (vec![all("call", None), GrantSpec::nothing("main", "two")], vec!["one"]),
            (vec![of("one", "call")], vec!["one"]),
        ] {
            let provider = Scanned::new(Arc::new(with_rpcs()));
            assert_eq!(provider.set_grants(grants).await.unwrap(), []);
            let names: Vec<String> = provider.rpcs().into_iter().map(|rpc| rpc.name).collect();
            assert_eq!(names, there);
            for name in ["one", "two", "nope"] {
                let mut transaction = provider.begin(true).await.unwrap();
                let called = transaction.call("main", name, Vec::new()).await;
                assert_eq!(called.is_ok(), there.contains(&name), "{name} of {there:?}");
            }
        }
    });
}

/// The tables shown, and what does not fit.
fn shown(grants: Vec<GrantSpec>) -> (Vec<String>, Vec<(String, String)>) {
    let provider = Scanned::new(Arc::new(with_rpcs()));
    let problems = provider.set_grants(grants).now_or_never().unwrap().unwrap();
    let mut tables: Vec<String> =
        provider.tables().into_iter().map(|t| format!("{}: {}", t.name, t.verbs.join(" "))).collect();
    tables.sort();
    (tables, problems)
}

#[test]
fn everything_is_what_has_no_entry_of_its_own() {
    assert_eq!(shown(vec![all("select", None)]).0, ["hidden: select", "items: select"]);
    assert_eq!(shown(vec![all("select", None), GrantSpec::nothing("main", "hidden")]).0, ["items: select"]);
    assert_eq!(shown(vec![of("items", "select")]).0, ["items: select"]);
    assert_eq!(shown(vec![all("insert", None)]).0, ["hidden: insert", "items: insert"]);
    assert_eq!(shown(vec![all("select", None), of("items", "insert")]).0, ["hidden: select", "items: insert"]);
}

#[test]
fn grants_that_do_not_fit_are_told_of() {
    for (grant, name, why) in [
        (of("nope", "select"), "main.nope", "no such table"),
        (GrantSpec::nothing("main", "nope"), "main.nope", "no such table"),
        (GrantSpec::new("\"main\"", "\"items\"", "select", None), "\"main\".\"items\"", "without SQL quotes"),
        (of("items", "call"), "main.items", "no such RPC"),
        (of("one", "select"), "main.one", "no such table"),
        (GrantSpec::new("main", "one", "call", Some("1 = 1")), "main.one", "call"),
        (of("items", "drop"), "main.items", "drop"),
        (all("drop", None), "*", "drop"),
        (all("select", Some("nope = 1")), "main.hidden", "nope"),
    ] {
        let (_, problems) = shown(vec![grant]);
        let (of, said) = &problems[0];
        assert!(of == name && said.contains(why), "{name}, {why}: {problems:?}");
    }
}

/// Not what all are granted either.
#[test]
fn a_table_whose_own_grant_does_not_fit_is_not_read() {
    n6k_fusion_testing::run(async {
        use n6k_fusion_testing::plans::{Functions, WIDTH, table};
        use n6k_fusion_testing::suite::{plan, read};
        let provider = Scanned::new(Arc::new(Memory::new(&[])));
        let own = GrantSpec::new("main", "hidden", "select", Some("gone = 1"));
        assert_eq!(provider.set_grants(vec![all("select", None), own]).await.unwrap().len(), 1);
        assert_eq!(provider.unservable().len(), 1);
        let hidden = plan(table(&["main", "hidden"]), WIDTH, &Functions::default());
        let error = read(&provider, hidden).await.unwrap_err();
        assert!(error.message.contains("\"main.hidden\" cannot be served: its schema changed"), "{error}");
        assert!(!error.message.contains("gone"), "{error}");
    });
}

/// Those bound to a connection too.
#[test]
fn grants_replaced_hold_at_once() {
    n6k_fusion_testing::run(async {
        use n6k_fusion_testing::plans::{Functions, WIDTH, table};
        use n6k_fusion_testing::suite::{plan, read};
        let provider = Scanned::new(Arc::new(Memory::new(&[row(1, "a", 1.0, "x"), row(2, "b", 1.0, "y")])));
        provider.set_grants(vec![all("select", None)]).await.unwrap();
        let bound = provider.bind(&Default::default()).unwrap().unwrap();
        let items = || plan(table(&["main", "items"]), WIDTH, &Functions::default());
        assert_eq!(read(&*bound, items()).await.unwrap().len(), 2);
        provider.set_grants(vec![GrantSpec::new("main", "items", "select", Some("cat = 'x'"))]).await.unwrap();
        assert_eq!(read(&*bound, items()).await.unwrap().len(), 1);
        provider.set_grants(Vec::new()).await.unwrap();
        read(&*bound, items()).await.unwrap_err();
    });
}
