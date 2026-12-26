//! The provider suite on a `Core`, and what it sends to each of its providers.

use std::sync::{Arc, Mutex};

use arrow::array::RecordBatch;
use arrow::util::display::array_value_to_string;
use futures::TryStreamExt;
use n6k_fusion_core::Core;
use n6k_fusion_protocol::pbjson_types::Any;
use n6k_fusion_protocol::provider::{
    Change, Commits, Error, ErrorKind, GrantSpec, Provider, Rows, Source, Transaction, Write, Written,
};
use n6k_fusion_protocol::substrait::proto::rel::RelType;
use n6k_fusion_protocol::substrait::proto::{CrossRel, ExtensionLeafRel, ExtensionMultiRel, Plan, Rel, plan_rel};
use n6k_fusion_testing::memory::{Memory, Row, granted, holding, row};
use n6k_fusion_testing::plans::{Functions, WIDTH, cast, field, filter, literal, select, table};
use n6k_fusion_testing::suite::{Makes, insert, plan, read};
use n6k_fusion_testing::wrapped::Wrapped;
use n6k_fusion_testing::{provider_suite, run};
use serde_json::{Value as Json, json};

struct OfOne;

impl Makes for OfOne {
    const ITEMS: &[&str] = &["d", "main", "items"];

    async fn make(rows: &[Row], grants: Vec<GrantSpec>) -> Arc<dyn Provider> {
        Arc::new(Core::new(vec![("d".to_owned(), granted(Memory::new(rows), grants))]))
    }
}

provider_suite!(OfOne);

/// What a provider is sent, and how often one is begun.
#[derive(Clone, Default)]
struct Recording {
    sent: Arc<Mutex<Vec<Plan>>>,
    /// Whether the source of each write came as a plan.
    written: Arc<Mutex<Vec<Option<bool>>>>,
    begun: Arc<Mutex<usize>>,
    ended: Arc<Mutex<Vec<&'static str>>>,
    /// Says that it supports more than it does.
    reads_tables_alone: bool,
    /// A function it says that it has, and does not run.
    refuses: Option<&'static str>,
}

impl Recording {
    fn sent(&self) -> Vec<Plan> {
        self.sent.lock().unwrap().clone()
    }

    /// `main.items`, holding `held()`, which commits as `commits` says.
    fn provider(&self, commits: Commits) -> Arc<dyn Provider> {
        self.lacking(commits, &[])
    }

    fn lacking(&self, commits: Commits, lacks: &'static [&'static str]) -> Arc<dyn Provider> {
        let of = self.clone();
        Wrapped::lacking(holding(&held()), commits, lacks, move |inner| {
            *of.begun.lock().unwrap() += 1;
            Box::new(Recorded { inner, of: of.clone() })
        })
    }
}

struct Recorded {
    inner: Box<dyn Transaction>,
    of: Recording,
}

#[async_trait::async_trait]
impl Transaction for Recorded {
    async fn read(&mut self, plan: Plan) -> Result<Rows, Error> {
        self.of.sent.lock().unwrap().push(plan.clone());
        if self.of.reads_tables_alone && !matches!(relation(&plan).rel_type, Some(RelType::Read(_))) {
            return Err(Error::not_implemented("only reads"));
        }
        let uses = n6k_fusion_protocol::plan::walk(&mut plan.clone(), |_| {})?;
        if self.of.refuses.is_some_and(|name| uses.functions.iter().any(|used| used == name)) {
            return Err(Error::not_implemented("it does not run that"));
        }
        self.inner.read(plan).await
    }

    async fn write(&mut self, change: Change) -> Result<Written, Error> {
        let is_plan = change.source.as_ref().map(|source| matches!(source, Source::Plan(_)));
        self.of.written.lock().unwrap().push(is_plan);
        assert_eq!(change.write.catalog, None);
        self.inner.write(change).await
    }

    async fn call(&mut self, schema: &str, name: &str, args: Vec<(String, rmpv::Value)>) -> Result<Rows, Error> {
        self.inner.call(schema, name, args).await
    }

    async fn commit(self: Box<Self>) -> Result<(), Error> {
        self.of.ended.lock().unwrap().push("commit");
        self.inner.commit().await
    }

    async fn rollback(self: Box<Self>) {
        self.of.ended.lock().unwrap().push("rollback");
        self.inner.rollback().await
    }
}

fn held() -> Vec<Row> {
    vec![row(1, "ann", 1.0, "x"), row(2, "bob", 2.0, "y")]
}

/// `a` and `b`, which commit so.
fn committing(a: Commits, b: Commits) -> (Core, Recording, Recording) {
    let (of_a, of_b) = (Recording::default(), Recording::default());
    let core = Core::new(vec![("a".to_owned(), of_a.provider(a)), ("b".to_owned(), of_b.provider(b))]);
    (core, of_a, of_b)
}

fn two() -> (Core, Recording, Recording) {
    committing(Commits::Transactions, Commits::Transactions)
}

const A: &[&str] = &["a", "main", "items"];
const B: &[&str] = &["b", "main", "items"];

/// Of `names`, the rows whose `cat` is `x`, as text of a cast.
fn in_x(names: &[&str]) -> Plan {
    let mut functions = Functions::default();
    let equal = functions.call("equal", "bool", &[cast(field(3), "string"), literal("string", "x")]);
    plan(filter(table(names), equal), WIDTH, &functions)
}

#[test]
fn plan_arrives_as_it_was_sent_but_for_the_catalog() {
    run(async {
        let (core, a, b) = two();
        assert_eq!(read(&core, in_x(B)).await.unwrap(), [held()[0].clone()]);
        assert_eq!(b.sent(), [in_x(&["main", "items"])]);
        assert_eq!((a.sent(), *a.begun.lock().unwrap()), (vec![], 0));
    });
}

/// `id = (SELECT id FROM names)`
fn subquery(names: &[&str]) -> Json {
    json!({ "subquery": { "scalar": { "input": table(names) } } })
}

fn relation(plan: &Plan) -> &Rel {
    match plan.relations[0].rel_type.as_ref().unwrap() {
        plan_rel::RelType::Root(root) => root.input.as_ref().unwrap(),
        plan_rel::RelType::Rel(relation) => relation,
    }
}

/// The relation of each plan a provider was sent.
fn relations(of: &Recording) -> Vec<Rel> {
    of.sent().iter().map(|plan| relation(plan).clone()).collect()
}

fn rel(json: Json) -> Rel {
    serde_json::from_value(json).unwrap()
}

const ITEMS: &[&str] = &["main", "items"];

async fn all(core: &dyn Provider, plan: Plan) -> Result<Vec<Vec<String>>, Error> {
    let mut transaction = core.begin(true).await?;
    let batches: Vec<RecordBatch> = transaction.read(plan).await?.batches.try_collect().await?;
    let mut said: Vec<Vec<String>> = Vec::new();
    for batch in &batches {
        for i in 0..batch.num_rows() {
            said.push(batch.columns().iter().map(|column| array_value_to_string(column, i).unwrap()).collect());
        }
    }
    said.sort();
    Ok(said)
}

fn ids(rows: &[Vec<String>]) -> Vec<&str> {
    rows.iter().map(|row| row[0].as_str()).collect()
}

#[test]
fn each_provider_of_a_plan_is_sent_its_own_part() {
    run(async {
        let mut functions = Functions::default();
        let in_x = |of: &[&str], functions: &mut Functions| {
            filter(table(of), functions.call("equal", "bool", &[field(3), literal("string", "x")]))
        };
        let same = functions.call("equal", "bool", &[field(0), field(WIDTH)]);
        let joined = json!({ "join": {
            "left": in_x(A, &mut functions), "right": table(B), "expression": same, "type": "JOIN_TYPE_INNER"
        } });
        let union = json!({ "set": { "inputs": [in_x(A, &mut functions), table(B)], "op": "SET_OP_UNION_ALL" } });
        let within = filter(
            in_x(A, &mut functions),
            json!({ "subquery": { "inPredicate": {
            "needles": [field(0)], "haystack": select(table(B), WIDTH, &[field(0)])
        } } }),
        );
        for (of, relation, width, found, of_b) in [
            ("a join", joined, 2 * WIDTH, vec!["1"], table(ITEMS)),
            ("a union", union, WIDTH, vec!["1", "1", "2"], table(ITEMS)),
            ("a subquery", within, WIDTH, vec!["1"], select(table(ITEMS), WIDTH, &[field(0)])),
        ] {
            let (core, a, b) = two();
            let rows = all(&core, plan(relation, width, &functions)).await.unwrap_or_else(|e| panic!("{of}: {e}"));
            assert_eq!(ids(&rows), found, "{of}");
            assert_eq!(relations(&a), [rel(in_x(ITEMS, &mut functions))], "{of}");
            assert_eq!(relations(&b), [rel(of_b)], "{of}");
        }
    });
}

/// `lacking` what the plan needs, it is sent what is below that.
#[test]
fn what_a_provider_lacks_runs_here() {
    run(async {
        let mut functions = Functions::default();
        let is_x = functions.call("equal", "bool", &[field(3), literal("string", "x")]);
        let upper = functions.call("upper", "string", &[field(1)]);
        let is_ann = functions.call("equal", "bool", &[upper.clone(), literal("string", "ANN")]);
        let both = functions.call("and", "bool", &[is_ann.clone(), is_x.clone()]);
        let of_x = |of: &[&str]| filter(table(of), is_x.clone());
        for (relation, width, sent) in [
            (select(of_x(A), WIDTH, &[field(0), upper]), 2, of_x(ITEMS)),
            (filter(of_x(A), is_ann), WIDTH, of_x(ITEMS)),
            // It is sent the part of a condition that it runs.
            (filter(table(A), both), WIDTH, of_x(ITEMS)),
        ] {
            let of = Recording::default();
            let core = Core::new(vec![("a".to_owned(), of.lacking(Commits::Transactions, &["upper"]))]);
            assert_eq!(ids(&all(&core, plan(relation, width, &functions)).await.unwrap()), ["1"]);
            assert_eq!(relations(&of), [rel(sent)]);
        }
    });
}

/// It says that it has `upper`, and refuses it once it is sent.
#[test]
fn condition_a_provider_refuses_runs_here_and_the_rest_there() {
    run(async {
        let mut functions = Functions::default();
        let is_x = functions.call("equal", "bool", &[field(3), literal("string", "x")]);
        let upper = functions.call("upper", "string", &[field(1)]);
        let is_ann = functions.call("equal", "bool", &[upper, literal("string", "ANN")]);
        let is_first = functions.call("lt", "bool", &[field(0), literal("i64", "2")]);
        let all_three = functions.call("and", "bool", &[is_x.clone(), is_ann, is_first.clone()]);
        let rest = functions.call("and", "bool", &[is_x, is_first]);
        for relation in [filter(table(A), all_three.clone()), select(filter(table(A), all_three), WIDTH, &[field(0)])] {
            let width = if relation.get("project").is_some() { 1 } else { WIDTH };
            let of = Recording { refuses: Some("upper"), ..Recording::default() };
            let core = Core::new(vec![("a".to_owned(), of.provider(Commits::Transactions))]);
            assert_eq!(ids(&all(&core, plan(relation, width, &functions)).await.unwrap()), ["1"]);
            assert_eq!(relations(&of).last(), Some(&rel(filter(table(ITEMS), rest.clone()))));
        }
    });
}

/// By names, it supports all of it.
#[test]
fn what_a_provider_turns_out_not_to_run_is_split() {
    run(async {
        let mut functions = Functions::default();
        let is_x = functions.call("equal", "bool", &[field(3), literal("string", "x")]);
        let twice = |of: &[&str]| filter(filter(table(of), is_x.clone()), is_x.clone());
        let of = Recording { reads_tables_alone: true, ..Recording::default() };
        let core = Core::new(vec![("a".to_owned(), of.provider(Commits::Transactions))]);
        assert_eq!(ids(&all(&core, plan(twice(A), WIDTH, &functions)).await.unwrap()), ["1"]);
        let once = filter(table(ITEMS), is_x.clone());
        assert_eq!(relations(&of), [rel(twice(ITEMS)), rel(once), rel(table(ITEMS))]);

        // Beside another's part too.
        let (of, other) = (Recording { reads_tables_alone: true, ..Recording::default() }, Recording::default());
        let core = Core::new(vec![
            ("a".to_owned(), of.provider(Commits::Transactions)),
            ("b".to_owned(), other.provider(Commits::Transactions)),
        ]);
        let union = json!({ "set": { "inputs": [filter(table(A), is_x), table(B)], "op": "SET_OP_UNION_ALL" } });
        assert_eq!(ids(&all(&core, plan(union, WIDTH, &functions)).await.unwrap()), ["1", "1", "2"]);
        assert_eq!((of.sent().len(), other.sent().len()), (2, 1));
    });
}

fn outer(at: usize) -> Json {
    json!({ "selection": { "directReference": { "structField": { "field": at } }, "outerReference": { "stepsOut": 1 } } })
}

/// Of one that reads the row it is worked out for, a provider is sent only what does not.
#[test]
fn subquery_that_reads_its_query_stays_with_it() {
    run(async {
        let mut functions = Functions::default();
        let same = functions.call("equal", "bool", &[field(0), outer(0)]);
        let is_x = functions.call("equal", "bool", &[field(3), literal("string", "x")]);
        let exists = |of: &[&str]| {
            let tuples = filter(filter(table(of), is_x.clone()), same.clone());
            json!({ "subquery": { "setPredicate": { "predicateOp": "PREDICATE_OP_EXISTS", "tuples": tuples } } })
        };
        let (core, a, b) = two();
        let rows = all(&core, plan(filter(table(A), exists(B)), WIDTH, &functions)).await.unwrap();
        assert_eq!(ids(&rows), ["1"]);
        assert_eq!(relations(&a), [rel(table(ITEMS))]);
        assert_eq!(relations(&b), [rel(filter(table(ITEMS), is_x.clone()))]);

        // Of one provider, both go together, below what that lacks.
        let of = Recording::default();
        let core = Core::new(vec![("a".to_owned(), of.lacking(Commits::Transactions, &["upper"]))]);
        let upper = functions.call("upper", "string", &[field(1)]);
        let whole = select(filter(table(A), exists(A)), WIDTH, &[field(0), upper]);
        assert_eq!(ids(&all(&core, plan(whole, 2, &functions)).await.unwrap()), ["1"]);
        assert_eq!(relations(&of), [rel(filter(table(ITEMS), exists(ITEMS)))]);
    });
}

fn extended(name: &str, detail: Json, inputs: Vec<Rel>) -> Rel {
    let detail = Some(Any {
        type_url: format!("type.googleapis.com/crossing.{name}"),
        value: detail.to_string().into_bytes().into(),
    });
    let rel_type = match inputs.is_empty() {
        true => RelType::ExtensionLeaf(ExtensionLeafRel { common: None, detail }),
        false => RelType::ExtensionMulti(ExtensionMultiRel { common: None, inputs, detail }),
    };
    Rel { rel_type: Some(rel_type) }
}

/// One that is read more than once is asked for as often.
#[test]
fn cte_of_several_providers() {
    run(async {
        let functions = Functions::default();
        let (core, a, b) = two();
        let read = || extended("CteRef", json!({ "cte": 1 }), vec![]);
        let cross = |left, right| Rel {
            rel_type: Some(RelType::Cross(Box::new(CrossRel {
                left: Some(Box::new(left)),
                right: Some(Box::new(right)),
                ..CrossRel::default()
            }))),
        };
        let body = cross(cross(read(), read()), rel(table(B)));
        let cte = extended("MaterializedCte", json!({ "cte": 1 }), vec![rel(table(A)), body]);
        let mut plan = plan(table(A), 3 * WIDTH, &functions);
        let Some(plan_rel::RelType::Root(root)) = &mut plan.relations[0].rel_type else { panic!("no root") };
        root.input = Some(cte);
        assert_eq!(all(&core, plan).await.unwrap().len(), 8);
        assert!(relations(&a).iter().all(|sent| *sent == rel(table(ITEMS))));
        assert_eq!((a.sent().len(), b.sent().len()), (2, 1));
    });
}

/// What each part is asked in is one transaction of its provider's.
#[test]
fn parts_of_one_provider_share_its_transaction() {
    run(async {
        let (core, a, b) = two();
        let cross = |left, right| json!({ "cross": { "left": left, "right": right } });
        let relation = cross(cross(table(A), table(B)), table(A));
        assert_eq!(all(&core, plan(relation, 3 * WIDTH, &Functions::default())).await.unwrap().len(), 8);
        assert_eq!((*a.begun.lock().unwrap(), *b.begun.lock().unwrap()), (1, 1));
    });
}

#[test]
fn catalog_it_does_not_hold_is_refused() {
    run(async {
        let (core, a, _) = two();
        for relation in [
            table(&["c", "main", "items"]),
            table(&["main", "items"]),
            table(&["items"]),
            filter(table(A), subquery(&["c", "main", "items"])),
        ] {
            let error = read(&core, plan(relation.clone(), WIDTH, &Functions::default())).await.unwrap_err();
            assert_eq!(error.kind, ErrorKind::Permission, "{relation}: {error}");
        }
        assert_eq!(*a.begun.lock().unwrap(), 0);
    });
}

#[test]
fn what_its_provider_does_not_support_is_not_sent() {
    run(async {
        let (core, a, _) = two();
        let mut functions = Functions::default();
        let getenv = functions.call("getenv", "bool", &[field(1)]);
        let error = read(&core, plan(filter(table(A), getenv), WIDTH, &functions)).await.unwrap_err();
        assert_eq!(
            (error.kind, error.message.as_str()),
            (ErrorKind::NotImplemented, "a does not serve the function getenv")
        );
        assert_eq!(*a.begun.lock().unwrap(), 0);
    });
}

/// `VALUES (7, 'n', 1.0, 'x')`
#[test]
fn plan_of_no_table_is_run() {
    run(async {
        let (core, _, _) = two();
        let mut values = table(A);
        let read_rel = values["read"].as_object_mut().unwrap();
        read_rel.remove("namedTable");
        let fields = json!([literal("i64", 7), literal("string", "n"), literal("fp64", 1.0), literal("string", "x")]);
        read_rel.insert("virtualTable".to_owned(), json!({ "expressions": [{ "fields": fields }] }));
        let found = read(&core, plan(values, WIDTH, &Functions::default())).await.unwrap();
        assert_eq!(found, [row(7, "n", 1.0, "x")]);
    });
}

/// It begins again there: the grants of the one before are not those of this.
#[test]
fn open_transaction_reads_what_is_served_now() {
    run(async {
        let (core, a, _) = two();
        let all = || plan(table(A), WIDTH, &Functions::default());
        let mut transaction = core.begin(false).await.unwrap();
        transaction.read(all()).await.unwrap();
        let hides = granted(Memory::new(&held()), vec![GrantSpec::new("main", "items", "select", Some("1 = 0"))]);
        core.serve(vec![("a".to_owned(), hides)]);
        let rows: Vec<_> = transaction.read(all()).await.unwrap().batches.try_collect().await.unwrap();
        assert_eq!(rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), 0);
        assert_eq!(a.sent().len(), 1);
        core.serve(Vec::new());
        assert_eq!(transaction.read(all()).await.map(drop).unwrap_err().kind, ErrorKind::Permission);
    });
}

// Writes

/// `DELETE FROM catalog.main.items`, or `USING` every row of `source`.
fn delete(catalog: &str, source: Option<&[&str]>) -> Change {
    let write: Write = serde_json::from_value(json!({
        "catalog": catalog, "table": "items", "verb": 3, "targetColumns": ["id", "name", "price", "cat"],
        "sourceWidth": if source.is_some() { WIDTH } else { 0 },
    }))
    .unwrap();
    let source = source.map(|names| Source::Plan(Box::new(serde_json::from_value(table(names)).unwrap())));
    Change { write, declared: Vec::new(), source, continues: false, more: false }
}

fn kind<T>(done: Result<T, Error>) -> Option<ErrorKind> {
    done.err().map(|error| error.kind)
}

#[test]
fn source_a_provider_holds_is_sent_as_a_plan_and_another_s_as_rows() {
    run(async {
        for (from, is_plan) in [(A, true), (B, false)] {
            let (core, a, b) = two();
            let mut transaction = core.begin(false).await.unwrap();
            let written = transaction.write(delete("a", Some(from))).await.unwrap();
            assert!(matches!(written, Written::Count(2)));
            assert_eq!(*a.written.lock().unwrap(), [Some(is_plan)]);
            assert_eq!((a.sent().len(), b.sent().len()), (0, usize::from(!is_plan)));
        }
    });
}

#[test]
fn a_transaction_writes_to_one_provider() {
    use Commits::{Alone, Transactions};
    run(async {
        for (a, b) in [(Transactions, Transactions), (Alone, Transactions), (Transactions, Alone), (Alone, Alone)] {
            let (core, _, of_b) = committing(a, b);
            let mut transaction = core.begin(false).await.unwrap();
            transaction.write(delete("a", None)).await.unwrap();
            assert_eq!(kind(transaction.write(delete("b", None)).await), Some(ErrorKind::Transaction), "{a:?}, {b:?}");
            assert!(of_b.written.lock().unwrap().is_empty());
            // The other may still be read.
            transaction.read(plan(table(B), WIDTH, &Functions::default())).await.unwrap();
        }
    });
}

/// It would not see what it wrote.
#[test]
fn what_has_no_transactions_is_not_used_again_once_it_is_written() {
    run(async {
        let (core, _, _) = committing(Commits::Alone, Commits::Transactions);
        let mut transaction = core.begin(false).await.unwrap();
        transaction.read(plan(table(A), WIDTH, &Functions::default())).await.unwrap();
        transaction.write(delete("a", None)).await.unwrap();
        let again = transaction.read(plan(table(A), WIDTH, &Functions::default())).await;
        assert_eq!(kind(again), Some(ErrorKind::Transaction));
        assert_eq!(kind(transaction.write(delete("a", None)).await), Some(ErrorKind::Transaction));
        assert_eq!(kind(transaction.write(delete("a", Some(A))).await), Some(ErrorKind::Transaction));

        let (core, _, _) = two();
        let mut transaction = core.begin(false).await.unwrap();
        transaction.write(delete("a", None)).await.unwrap();
        transaction.read(plan(table(A), WIDTH, &Functions::default())).await.unwrap();
        transaction.write(delete("a", None)).await.unwrap();
    });
}

#[test]
fn write_to_a_catalog_it_does_not_hold_is_refused() {
    run(async {
        let (core, a, b) = two();
        let mut transaction = core.begin(false).await.unwrap();
        for change in [delete("c", None), delete("a", Some(&["c", "main", "items"]))] {
            assert_eq!(kind(transaction.write(change).await), Some(ErrorKind::Permission));
        }
        assert!(a.written.lock().unwrap().is_empty() && b.written.lock().unwrap().is_empty());
    });
}

#[test]
fn both_ends_reach_each_provider() {
    run(async {
        for end in ["commit", "rollback"] {
            let (core, a, b) = two();
            let mut transaction = core.begin(false).await.unwrap();
            transaction.write(delete("a", Some(B))).await.unwrap();
            match end {
                "commit" => transaction.commit().await.unwrap(),
                _ => transaction.rollback().await,
            }
            assert_eq!((&*a.ended.lock().unwrap(), &*b.ended.lock().unwrap()), (&vec![end], &vec![end]));
        }
    });
}

/// A provider served in place of the one a transaction has written to: that transaction goes on with the one it began.
#[test]
fn transaction_that_wrote_goes_on_once_its_provider_is_replaced() {
    run(async {
        let (core, of_a, _) = two();
        let mut transaction = core.begin(false).await.unwrap();
        let mut new = insert::<OfOne>(&[row(9, "new", 9.0, "x")]);
        new.write.catalog = Some("a".to_owned());
        transaction.write(new).await.unwrap();
        let replaced = Recording::default();
        core.serve(vec![("a".to_owned(), replaced.provider(Commits::Transactions))]);
        let read = transaction.read(plan(table(A), WIDTH, &Functions::default())).await;
        read.unwrap_or_else(|e| panic!("{e}"));
        transaction.commit().await.unwrap();
        assert_eq!(*of_a.ended.lock().unwrap(), ["commit"]);
        assert_eq!(*replaced.begun.lock().unwrap(), 0);
    });
}

/// What it reads of a table where it reads it alone: all its columns, in their order there, and those it wants of them.
#[test]
fn table_read_alone_is_read_as_it_is_there() {
    run(async {
        let mut functions = Functions::default();
        let is_x = functions.call("equal", "bool", &[field(3), literal("string", "x")]);
        let of = Recording { reads_tables_alone: true, ..Recording::default() };
        let core = Core::new(vec![("a".to_owned(), of.provider(Commits::Transactions))]);
        let read = select(filter(table(A), is_x), WIDTH, &[field(2), field(0)]);
        assert_eq!(all(&core, plan(read, 2, &functions)).await.unwrap(), [["1.0", "1"]]);
        let sent = relations(&of).pop().unwrap();
        let Some(RelType::Read(read)) = sent.rel_type else { panic!("not a read: {sent:?}") };
        assert_eq!(read.base_schema.unwrap().names, ["id", "name", "price", "cat"]);
    });
}
