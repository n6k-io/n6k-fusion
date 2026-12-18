//! Which of a database's tables and RPCs its grants show, by name or all at once.

use async_trait::async_trait;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::error::Result;
use datafusion::logical_expr::LogicalPlan;
use n6k_fusion_core::database::{Answer, Commits, Database, RpcFunction, TableInfo, Unservable};
use n6k_fusion_core::grants::{Governed, GrantSpec};
use n6k_fusion_core::transaction::Transaction;
use n6k_fusion_core::write::{Output, Plan};
use n6k_fusion_crossing::frame::*;
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{self, Memory, batch, row};
use n6k_fusion_testing::plans::all_of;
use n6k_fusion_testing::{run, serving};
use rmpv::Value;

struct Answers;

#[async_trait]
impl RpcFunction for Answers {
    async fn call(&self, _: Vec<(String, Value)>) -> std::result::Result<(SchemaRef, Answer), String> {
        memory::answer(vec![batch(&[row(1, "a", 1.0, "x")])])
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
fn those_that_do_not_fit_are_there_and_broken() {
    let grants =
        vec![all("select", None), GrantSpec::new("main", "hidden", "select", Some("gone = 1")), of("nope", "select")];
    let (governed, problems) = Governed::of_those_that_fit(&database(), grants, None);
    let of: Vec<&str> = problems.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(of, ["main.hidden", "main.nope"]);
    let mut tables: Vec<_> = governed.tables().into_iter().map(|t| t.name).collect();
    tables.sort();
    assert_eq!(tables, ["hidden", "items"]);
    assert!(!governed.grant("main", "hidden", "select").given());
    run(async {
        let mut client = Client::new(&serving([("d", Arc::new(governed))]), &["d"]).await;
        assert!(client.alone(1, &all_of(&["main", "items"])).await.is_ok());
        let error = client.alone(1, &all_of(&["main", "hidden"])).await.unwrap_err();
        assert!(error.contains("\"d.main.hidden\" cannot be served: its schema changed"), "{error}");
        assert!(!error.contains("gone"), "{error}");
    });
}

/// Has `items`, and one that cannot be served.
struct HasOdd(Arc<dyn Database>, &'static str);

#[async_trait]
impl Database for HasOdd {
    fn tables(&self) -> Vec<TableInfo> {
        self.0.tables().into_iter().filter(|t| t.name == "items").collect()
    }

    fn unservable(&self) -> Vec<Unservable> {
        let (schema, name) = ("main".to_owned(), self.1.to_owned());
        vec![Unservable { schema, name, is_rpc: false, why: "of type BIT".to_owned(), told: "it is odd" }]
    }

    fn refuses(&self, _: &str, _: &str, verb: &str) -> Option<String> {
        (verb == "delete").then(|| "nothing is deleted".to_owned())
    }

    fn can_run(&self, read: &LogicalPlan) -> bool {
        self.0.can_run(read)
    }

    fn commits(&self) -> Commits {
        self.0.commits()
    }

    async fn begin(&self, single_read: bool) -> Result<Arc<dyn Transaction>> {
        self.0.begin(single_read).await
    }

    async fn execute(&self, transaction: Arc<dyn Transaction>, plan: Plan) -> Result<Output> {
        self.0.execute(transaction, plan).await
    }
}

#[test]
fn what_cannot_be_served_is_refused_if_it_is_granted() {
    let with = |grants: Vec<GrantSpec>| Governed::new(Arc::new(HasOdd(database(), "odd")), grants).err();
    assert!(with(vec![all("select", None)]).unwrap().contains("main.odd: of type BIT; to leave it out"));
    assert!(with(vec![of("odd", "select")]).unwrap().contains("main.odd: of type BIT"));
    assert_eq!(with(vec![of("items", "select")]), None);
    assert_eq!(with(vec![all("call", None)]), None);
    assert_eq!(with(vec![all("select", None), nothing("odd")]), None);
}

#[test]
fn verb_that_can_never_be_is_refused_by_name() {
    let with = |grants: Vec<GrantSpec>| Governed::new(Arc::new(HasOdd(database(), "odd")), grants).err();
    let error = with(vec![of("items", "delete")]).unwrap();
    assert_eq!(error, "main.items: delete cannot be granted: nothing is deleted");
    assert_eq!(with(vec![all("delete", None), nothing("odd")]), None);
}

#[test]
fn table_that_breaks_keeps_the_columns_it_had() {
    let grants = || vec![all("select", None)];
    let (before, _) = Governed::of_those_that_fit(&database(), grants(), None);
    let odd: Arc<dyn Database> = Arc::new(HasOdd(database(), "hidden"));
    let (now, problems) = Governed::of_those_that_fit(&odd, grants(), Some(&before));
    assert_eq!(problems.len(), 1);
    let columns = |of: &Governed| of.table("main", "hidden").unwrap().columns.arrow().clone();
    assert_eq!(columns(&now), columns(&before));
    let (gone, _) = Governed::of_those_that_fit(&(Arc::new(HasOdd(database(), "odd")) as _), grants(), Some(&before));
    assert!(gone.table("main", "hidden").is_none());
}

#[test]
fn table_granted_by_name_that_is_gone_is_there_and_broken() {
    let grants = || vec![of("hidden", "select"), of("items", "select")];
    let (before, _) = Governed::of_those_that_fit(&database(), grants(), None);
    let gone: Arc<dyn Database> = Arc::new(HasOdd(database(), "odd"));
    let (now, problems) = Governed::of_those_that_fit(&gone, grants(), Some(&before));
    let of: Vec<&str> = problems.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(of, ["main.hidden"]);
    assert!(now.table("main", "hidden").is_some());
    run(async {
        let mut client = Client::new(&serving([("d", Arc::new(now))]), &["d"]).await;
        assert!(client.alone(1, &all_of(&["main", "items"])).await.is_ok());
        let error = client.alone(1, &all_of(&["main", "hidden"])).await.unwrap_err();
        let told = "\"d.main.hidden\" cannot be served: it no longer exists in its source database";
        assert!(error.contains(told), "{error}");
    });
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
