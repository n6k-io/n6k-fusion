//! One provider over another, under grants of its own: those of the one beneath, and then its own. The one beneath
//! applies a filter where it can, and this where not.

use std::sync::Arc;

use n6k_fusion_protocol::provider::{Commits, GrantSpec, Provider};
use n6k_fusion_provider_narrowed::Narrowed;
use n6k_fusion_scan::Scanned;
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{Memory, Row, everything, row, rows};
use n6k_fusion_testing::plans::{self, captured};
use n6k_fusion_testing::suite::Makes;
use n6k_fusion_testing::wrapped::Wrapped;
use n6k_fusion_testing::{contract, run, serving};
use serde_json::Value as Json;

/// Of `memory`, whose provider applies a filter as `Granted` unless `LACKS` says it does not.
struct Of<const LACKS: bool>(Arc<Memory>);

fn beneath(memory: Arc<Memory>, inner: Vec<GrantSpec>, lacks: bool) -> Arc<dyn Provider> {
    let provider = Scanned::new(memory as _);
    use futures::FutureExt;
    assert_eq!(provider.set_grants(inner).now_or_never().unwrap().unwrap(), []);
    let lacks: &'static [&'static str] = if lacks { &["crossing.Granted"] } else { &[] };
    Wrapped::lacking(Arc::new(provider), Commits::Alone, lacks, |begun| begun)
}

fn catalog(memory: Arc<Memory>, inner: Vec<GrantSpec>, lacks: bool) -> Arc<dyn Provider> {
    Arc::new(Narrowed::new(beneath(memory, inner, lacks)))
}

impl<const LACKS: bool> contract::Provider for Of<LACKS> {
    const VERBS: &[&str] = &["select", "insert", "update", "delete"];

    async fn make(rows: &[Row]) -> Self {
        Self(Arc::new(Memory::new(rows)))
    }

    fn provider(&self) -> Arc<dyn Provider> {
        catalog(Arc::clone(&self.0), everything(), LACKS)
    }

    async fn stored(&self) -> Vec<Row> {
        self.0.stored()
    }
}

impl<const LACKS: bool> Makes for Of<LACKS> {
    const ITEMS: &[&str] = &["main", "items"];

    async fn make(rows: &[Row], grants: Vec<GrantSpec>) -> Arc<dyn Provider> {
        let provider = catalog(Arc::new(Memory::new(rows)), everything(), LACKS);
        assert_eq!(provider.set_grants(grants).await.unwrap(), []);
        provider
    }
}

/// The whole contract and suite.
macro_rules! of_all {
    ($module:ident, $lacks:literal) => {
        mod $module {
            n6k_fusion_testing::provider_contract!(super::Of<$lacks>);
            n6k_fusion_testing::provider_suite!(super::Of<$lacks>);
        }
    };
}

of_all!(applied_by_its_provider, false);
of_all!(applied_here, true);

fn four() -> Vec<Row> {
    vec![row(1, "ann", 1.0, "x"), row(2, "bob", 2.0, "y"), row(3, "cy", 3.0, "x"), row(4, "dee", 10.0, "y")]
}

fn items(grants: &[(&str, Option<&str>)]) -> Vec<GrantSpec> {
    grants.iter().map(|(verb, filter)| GrantSpec::new("main", "items", verb, *filter)).collect()
}

const VERBS: [&str; 4] = ["select", "insert", "update", "delete"];

async fn nested(memory: &Arc<Memory>, inner: Vec<GrantSpec>, outer: Vec<GrantSpec>, lacks: bool) -> Client {
    let provider = catalog(Arc::clone(memory), inner, lacks);
    assert_eq!(provider.set_grants(outer).await.unwrap(), []);
    Client::new(&serving([("d", provider)]), &["d"]).await
}

async fn ids(client: &mut Client) -> Result<Vec<i64>, String> {
    let found = client.alone(1, &plans::all_of(&["d", "main", "items"])).await?;
    let mut ids: Vec<i64> = rows(&found).iter().map(|row| row.0).collect();
    ids.sort_unstable();
    Ok(ids)
}

#[test]
fn rows_both_show_are_read() {
    run(async {
        for lacks in [false, true] {
            let memory = Arc::new(Memory::new(&four()));
            let inner = items(&VERBS.map(|verb| (verb, Some("cat = 'x'"))));
            let mut client = nested(&memory, inner, items(&[("select", Some("id > 1"))]), lacks).await;
            assert_eq!(ids(&mut client).await, Ok(vec![3]), "{lacks}");
        }
    });
}

#[test]
fn both_read_the_context() {
    run(async {
        for lacks in [false, true] {
            let memory = Arc::new(Memory::new(&four()));
            let inner = Scanned::new(Arc::clone(&memory) as _);
            assert_eq!(inner.set_grants(items(&[("select", Some("cat = $cat"))])).await.unwrap(), []);
            let lacking: &'static [&'static str] = if lacks { &["crossing.Granted"] } else { &[] };
            let inner = Wrapped::lacking(Arc::new(inner), Commits::Alone, lacking, |begun| begun);
            let outer = Narrowed::new(inner);
            assert_eq!(outer.set_grants(items(&[("select", Some("name = $sub"))])).await.unwrap(), []);
            let served = serving([("d", Arc::new(outer) as Arc<dyn Provider>)]);
            let being = |values: &[(&str, &str)]| {
                Arc::new(values.iter().map(|(name, value)| ((*name).to_owned(), (*value).into())).collect())
            };
            for (cat, expected) in [("x", vec![1]), ("y", vec![])] {
                let mut client = Client::with_context(&served, being(&[("sub", "ann"), ("cat", cat)]), &["d"]).await;
                assert_eq!(ids(&mut client).await, Ok(expected), "{lacks}");
            }
            for lacks_name in ["sub", "cat"] {
                let has = if lacks_name == "sub" { "cat" } else { "sub" };
                let client = Client::with_context(&served, being(&[(has, "ann")]), &[]).await;
                let mut client = client;
                let refused = client.open(1, "d").await;
                let said = refused.str("exception_message").unwrap_or_default().to_owned();
                assert!(said.contains(lacks_name), "{lacks}: {said}");
            }
        }
    });
}

/// What a write reaches and writes is held to the grants here, as to those beneath.
#[test]
fn writes_keep_to_the_grants_here() {
    run(async {
        let memory = Arc::new(Memory::new(&four()));
        let grants = [
            ("select", Some("cat = 'x'")),
            ("update", Some("id < 3")),
            ("delete", None),
            ("insert", Some("cat = 'x'")),
        ];
        let mut client = nested(&memory, everything(), items(&grants), false).await;
        let link = client.link(1, None);
        let set = |name: &str| {
            captured(
                "update",
                &[
                    ("condition", Json::Null),
                    ("setColumns", serde_json::json!(["name"])),
                    ("values", serde_json::json!([plans::literal("string", name)])),
                ],
            )
        };
        assert_eq!(client.run(link, &set("new")).await.map(|rows| written(&rows)), Ok(1));
        client.end(link, "COMMIT").await.unwrap();
        let named = |id: i64| memory.stored().into_iter().find(|row| row.0 == id).and_then(|row| row.1);
        assert_eq!(
            (named(1), named(2), named(3)),
            (Some("new".to_owned()), Some("bob".to_owned()), Some("cy".to_owned()))
        );

        let link = client.link(1, None);
        let error =
            client.insert(link, "", &n6k_fusion_testing::memory::batch(&[row(5, "no", 1.0, "y")])).await.unwrap_err();
        assert!(error.contains("insert policy"), "{error}");
        assert_eq!(memory.stored().len(), 4);
    });
}

/// How many rows a write's answer says it wrote.
fn written(rows: &[arrow::array::RecordBatch]) -> i64 {
    use arrow::array::AsArray;
    rows.iter()
        .map(|batch| batch.column(0).as_primitive::<arrow::datatypes::Int64Type>().values().iter().sum::<i64>())
        .sum()
}

/// It may not be filtered where it is read, so it is not read.
#[test]
fn table_whose_reading_can_fail_is_not_read_here() {
    use async_trait::async_trait;
    use n6k_fusion_protocol::provider::{
        Context, Error, Problems, RpcSignature, Supported, Supports, Table, Transaction, Unbound, Unservable,
    };
    struct Failing(Arc<dyn Provider>);
    #[async_trait]
    impl Provider for Failing {
        fn tables(&self) -> Vec<Table> {
            let fails = |table| Table { reading_can_fail: true, ..table };
            self.0.tables().into_iter().map(fails).collect()
        }
        fn unservable(&self) -> Vec<Unservable> {
            self.0.unservable()
        }
        async fn set_grants(&self, grants: Vec<GrantSpec>) -> Result<Problems, Error> {
            self.0.set_grants(grants).await
        }
        fn rpcs(&self) -> Vec<RpcSignature> {
            Vec::new()
        }
        async fn supports(&self, asked: &Supports) -> Supported {
            self.0.supports(asked).await
        }
        fn commits(&self) -> Commits {
            Commits::Alone
        }
        fn limits(&self) -> Vec<Arc<n6k_fusion_protocol::limits::DatabaseLimits>> {
            Vec::new()
        }

        fn bind(&self, _: &Context) -> Result<Option<Arc<dyn Provider>>, Unbound> {
            Ok(None)
        }
        async fn reopened(&self) -> Result<Option<(Arc<dyn Provider>, Problems)>, Error> {
            Ok(None)
        }
        async fn begin(&self, single_read: bool) -> Result<Box<dyn Transaction>, Error> {
            self.0.begin(single_read).await
        }
    }
    run(async {
        for (lacks, served) in [(false, true), (true, false)] {
            let inner = Arc::new(Failing(beneath(Arc::new(Memory::new(&four())), everything(), lacks)));
            let outer = Narrowed::new(inner);
            assert_eq!(outer.set_grants(items(&[("select", Some("cat = 'x'"))])).await.unwrap(), []);
            let mut client = Client::new(&serving([("d", Arc::new(outer) as Arc<dyn Provider>)]), &["d"]).await;
            assert_eq!(ids(&mut client).await.is_ok(), served, "{lacks}");
        }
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
                let provider = catalog(Arc::clone(&memory), inner, false);
                // A verb its provider does not take cannot be granted.
                provider.set_grants(outer).await.unwrap();
                let mut client = Client::new(&serving([("d", provider)]), &["d"]).await;
                let error = match verb {
                    "insert" => {
                        let link = client.link(1, None);
                        client.insert(link, "", &n6k_fusion_testing::memory::batch(&[row(5, "no", 1.0, "x")])).await
                    }
                    _ => {
                        let link = client.link(1, None);
                        client.run(link, &captured(verb, &[])).await.map(drop)
                    }
                };
                let error = error.unwrap_err();
                let refused = error.contains("does not take") || error.contains("no longer fits its grant");
                assert!(refused, "{verb}: {error}");
                assert_eq!(memory.stored(), four(), "{verb}");
            }
        }
    });
}

#[test]
fn granted_is_what_its_provider_is_given() {
    run(async {
        let memory = Arc::new(Memory::new(&four()));
        let mut client =
            nested(&memory, everything(), items(&[("select", Some("price < 5 AND name <> 'bob'"))]), false).await;
        assert_eq!(ids(&mut client).await, Ok(vec![1, 3]));
    });
}

/// A catalog of one: each applies its filter.
#[test]
fn catalogs_of_catalogs_each_narrow_the_rows() {
    run(async {
        let memory = Arc::new(Memory::new(&four()));
        let inner = catalog(Arc::clone(&memory), everything(), false);
        assert_eq!(inner.set_grants(items(&[("select", Some("cat = 'x'"))])).await.unwrap(), []);
        let outer = Narrowed::new(inner);
        assert_eq!(outer.set_grants(items(&[("select", Some("id > 1"))])).await.unwrap(), []);
        let mut client = Client::new(&serving([("d", Arc::new(outer) as Arc<dyn Provider>)]), &["d"]).await;
        assert_eq!(ids(&mut client).await, Ok(vec![3]));
    });
}

/// `name = $sub`: each client changes its own row alone.
#[test]
fn each_client_writes_its_own_rows() {
    run(async {
        let memory = Arc::new(Memory::new(&four()));
        let own = Some("name = $sub");
        let provider = catalog(Arc::clone(&memory), everything(), false);
        assert_eq!(provider.set_grants(items(&[("select", own), ("update", own)])).await.unwrap(), []);
        let served = serving([("d", provider)]);
        for (who, price) in [("ann", 7.0), ("bob", 8.0)] {
            let context = Arc::new([("sub".to_owned(), who.into())].into());
            let mut client = Client::with_context(&served, context, &["d"]).await;
            let set = captured(
                "update",
                &[
                    ("condition", Json::Null),
                    ("setColumns", serde_json::json!(["price"])),
                    ("values", serde_json::json!([plans::literal("fp64", price)])),
                ],
            );
            let link = client.link(1, None);
            assert_eq!(client.run(link, &set).await.map(|rows| written(&rows)), Ok(1), "{who}");
            client.end(link, "COMMIT").await.unwrap();
        }
        let prices: Vec<Option<f64>> = memory.stored().into_iter().map(|row| row.2).collect();
        assert_eq!(prices, [Some(7.0), Some(8.0), Some(3.0), Some(10.0)]);
    });
}

/// Its condition fails on a row the grant hides, which it never runs on.
#[test]
fn a_condition_runs_on_no_hidden_row() {
    run(async {
        let held = [row(1, "1", 1.0, "x"), row(2, "HIDDEN", 2.0, "y")];
        let memory = Arc::new(Memory::new(&held));
        let grants = items(&[("select", Some("cat = 'x'")), ("update", None)]);
        let mut client = nested(&memory, everything(), grants, false).await;
        let as_number = serde_json::json!({ "cast": {
            "type": plans::nullable_type("i64"), "input": plans::field(1), "failureBehavior": "FAILURE_BEHAVIOR_THROW_EXCEPTION"
        } });
        let one = serde_json::json!({ "scalarFunction": {
            "functionReference": 1, "outputType": plans::nullable_type("bool"),
            "arguments": [{ "value": as_number }, { "value": plans::literal("i64", 1) }]
        } });
        let set = captured(
            "update",
            &[
                ("condition", one),
                ("setColumns", serde_json::json!(["price"])),
                ("values", serde_json::json!([plans::literal("fp64", 9.0)])),
            ],
        );
        let link = client.link(1, None);
        assert_eq!(client.run(link, &set).await.map(|rows| written(&rows)), Ok(1));
        client.end(link, "COMMIT").await.unwrap();
        assert_eq!(memory.stored()[0].2, Some(9.0));
    });
}

/// Tells of each write it is given: whether its source is rows, and whether it has a condition.
struct Told(Box<dyn n6k_fusion_protocol::provider::Transaction>, Arc<std::sync::Mutex<Vec<(bool, bool)>>>);

#[async_trait::async_trait]
impl n6k_fusion_protocol::provider::Transaction for Told {
    async fn read(
        &mut self,
        plan: n6k_fusion_protocol::substrait::proto::Plan,
    ) -> Result<n6k_fusion_protocol::provider::Rows, n6k_fusion_protocol::provider::Error> {
        self.0.read(plan).await
    }

    async fn write(
        &mut self,
        change: n6k_fusion_protocol::provider::Change,
    ) -> Result<n6k_fusion_protocol::provider::Written, n6k_fusion_protocol::provider::Error> {
        let rows = matches!(change.source, Some(n6k_fusion_protocol::provider::Source::Rows(_)));
        self.1.lock().unwrap().push((rows, change.write.condition.is_some()));
        self.0.write(change).await
    }

    async fn call(
        &mut self,
        schema: &str,
        name: &str,
        args: Vec<(String, rmpv::Value)>,
    ) -> Result<n6k_fusion_protocol::provider::Rows, n6k_fusion_protocol::provider::Error> {
        self.0.call(schema, name, args).await
    }

    async fn commit(self: Box<Self>) -> Result<(), n6k_fusion_protocol::provider::Error> {
        self.0.commit().await
    }

    async fn rollback(self: Box<Self>) {
        self.0.rollback().await
    }
}

/// A client of `Narrowed` under `grants` over `memory`, and what the provider beneath is told of each write.
async fn told(memory: &Arc<Memory>, grants: Vec<GrantSpec>) -> (Client, Arc<std::sync::Mutex<Vec<(bool, bool)>>>) {
    let told: Arc<std::sync::Mutex<Vec<(bool, bool)>>> = Arc::default();
    let held = Scanned::new(Arc::clone(memory) as _);
    assert_eq!(held.set_grants(everything()).await.unwrap(), []);
    let keeps = Arc::clone(&told);
    let beneath =
        Wrapped::lacking(Arc::new(held), Commits::Alone, &[], move |begun| Box::new(Told(begun, Arc::clone(&keeps))));
    let narrowed = Narrowed::new(beneath);
    assert_eq!(narrowed.set_grants(grants).await.unwrap(), []);
    (Client::new(&serving([("d", Arc::new(narrowed) as Arc<dyn Provider>)]), &["d"]).await, told)
}

/// What the provider beneath is given of a write a grant here narrows: rows, and which of its own they are.
#[test]
fn beneath_is_sent_rows_by_their_keys() {
    run(async {
        let memory = Arc::new(Memory::new(&four()));
        let (mut client, told) = told(&memory, items(&[("select", Some("cat = 'x'")), ("delete", None)])).await;
        let link = client.link(1, None);
        let deleted = client.run(link, &captured("delete", &[("condition", Json::Null)])).await;
        assert_eq!(deleted.map(|rows| written(&rows)), Ok(2));
        client.end(link, "COMMIT").await.unwrap();
        assert_eq!(*told.lock().unwrap(), [(true, true)]);
        assert_eq!(memory.stored().into_iter().map(|row| row.0).collect::<Vec<_>>(), [2, 4]);
    });
}

/// `UPDATE items SET price = h.price FROM hidden h WHERE <condition>`, of `hidden` as a grant here shows it: sent whole
/// where its condition can fail on no row of `hidden`, and worked out here where it can.
#[test]
fn write_of_a_source_shown_in_part_is_sent_whole_where_nothing_can_fail() {
    run(async {
        let plan = |condition: Json| {
            let fixture = plans::fixture("update_from_same")
                .to_string()
                .replace("\"more\"", "\"hidden\"")
                .replace("\"db\"", "\"d\"");
            let mut plan: Json = serde_json::from_str(&fixture).unwrap();
            let write =
                plan.pointer_mut("/relations/0/root/input/extensionSingle/input/extensionSingle/detail").unwrap();
            write["condition"] = condition;
            plan
        };
        let same = |left: Json| {
            serde_json::json!({ "scalarFunction": {
            "functionReference": 1, "outputType": plans::nullable_type("bool"),
            "arguments": [{ "value": left }, { "value": plans::field(4) }]
        } })
        };
        let as_number = serde_json::json!({ "cast": {
            "type": plans::nullable_type("i64"), "input": plans::field(2), "failureBehavior": "FAILURE_BEHAVIOR_THROW_EXCEPTION"
        } });
        for (condition, as_rows) in [(same(plans::field(0)), false), (same(as_number), true)] {
            let memory = Arc::new(Memory::new(&four()));
            let mut grants = items(&[("select", None), ("update", None)]);
            grants.push(GrantSpec::new("main", "hidden", "select", Some("id >= 0")));
            let (mut client, told) = told(&memory, grants).await;
            let link = client.link(1, None);
            client.run(link, &plan(condition)).await.unwrap();
            client.end(link, "COMMIT").await.unwrap();
            assert_eq!(told.lock().unwrap().first().map(|(rows, _)| *rows), Some(as_rows), "{as_rows}");
        }
    });
}

/// Of one statement, a change for each clause: worked out together, and written beneath once the last is.
#[test]
fn changes_of_one_statement_are_written_together() {
    use n6k_fusion_protocol::provider::Provider as _;
    run(async {
        let memory = Arc::new(Memory::new(&four()));
        let told_of: Arc<std::sync::Mutex<Vec<(bool, bool)>>> = Arc::default();
        let held = Scanned::new(Arc::clone(&memory) as _);
        assert_eq!(held.set_grants(everything()).await.unwrap(), []);
        let keeps = Arc::clone(&told_of);
        let beneath = Wrapped::lacking(Arc::new(held), Commits::Alone, &[], move |begun| {
            Box::new(Told(begun, Arc::clone(&keeps)))
        });
        let narrowed = Narrowed::new(beneath);
        let grants = items(&[("select", Some("cat = 'x'")), ("update", None), ("delete", None)]);
        assert_eq!(narrowed.set_grants(grants).await.unwrap(), []);
        let mut functions = plans::Functions::captured();
        let one = functions.call("equal", "bool", &[plans::field(0), plans::literal("i64", 1)]);
        let three = functions.call("equal", "bool", &[plans::field(0), plans::literal("i64", 3)]);
        let set = |condition: &Json, price: f64| {
            serde_json::json!({
                "verb": 2, "condition": condition, "setColumns": ["price"], "values": [plans::literal("fp64", price)]
            })
        };
        let mut update = n6k_fusion_testing::suite::change::<Of<false>>(set(&one, 9.0), &functions, None);
        let mut other = n6k_fusion_testing::suite::change::<Of<false>>(set(&three, 8.0), &functions, None);
        (update.more, other.continues) = (true, true);
        let mut transaction = narrowed.begin(false).await.unwrap();
        transaction.write(update).await.unwrap();
        assert!(told_of.lock().unwrap().is_empty());
        transaction.write(other).await.unwrap();
        transaction.commit().await.unwrap();
        assert_eq!(told_of.lock().unwrap().len(), 1);
        let stored: Vec<(i64, Option<f64>)> = memory.stored().into_iter().map(|row| (row.0, row.2)).collect();
        assert_eq!(stored, [(1, Some(9.0)), (2, Some(2.0)), (3, Some(8.0)), (4, Some(10.0))]);
    });
}
