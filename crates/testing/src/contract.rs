//! What every provider must do alike. `provider_contract!(P)` makes a test of each, for the provider `P`.

use std::sync::Arc;

use n6k_fusion_common::context::Context;
use n6k_fusion_crossing::frame::*;
use n6k_fusion_crossing::served::Served;
use n6k_fusion_protocol::provider::{self, GrantSpec};
use serde_json::{Value as Json, json};

use crate::client::{Client, Link};
use crate::memory::{Row, SECRET, batch, row, rows};
use crate::plans::{self, Functions, WIDTH, captured, cast, field, filter, literal, select};
use crate::serving;

pub trait Provider: Sized + Send + Sync + 'static {
    /// What `main.items` takes.
    const VERBS: &[&str];
    /// Holds `rows` in `main.items`, and `SECRET` in `main.hidden`.
    fn make(rows: &[Row]) -> impl Future<Output = Self> + Send;
    fn provider(&self) -> Arc<dyn provider::Provider>;
    /// What `main.items` holds, by id.
    fn stored(&self) -> impl Future<Output = Vec<Row>> + Send;
    /// Under those of `grants` that it can have.
    fn governed(&self, mut grants: Vec<GrantSpec>) -> impl Future<Output = Arc<dyn provider::Provider>> + Send {
        async move {
            for grant in &mut grants {
                grant.verbs.retain(|spec| Self::VERBS.contains(&spec.verb.as_str()));
            }
            grants.retain(|grant| !grant.verbs.is_empty());
            let provider = self.provider();
            assert_eq!(provider.set_grants(grants).await.unwrap(), []);
            self.served(provider)
        }
    }
    /// What a server is given, of a `provider` that has its grants.
    fn served(&self, provider: Arc<dyn provider::Provider>) -> Arc<dyn provider::Provider> {
        provider
    }
}

#[macro_export]
macro_rules! provider_contract {
    ($provider:ty) => {
        $crate::provider_contract!($provider:
            reads, writes, change_of_no_rows, awkward_strings,
            committed_insert_is_saved, committed_update_is_saved, committed_delete_is_saved,
            rolled_back_writes_are_not_saved, writes_of_a_lost_client_are_not_saved,
            select_filter_hides_rows, changes_reach_only_granted_rows, insert_policy, update_policy,
            update_reaches_by_one_filter_and_checks_by_another, update_with_only_a_check_reaches_every_row,
            update_filter_and_check_read_the_context,
            ungranted_verbs_are_refused, ungranted_table_is_unreachable,
            each_client_reaches_its_own_rows, missing_context_refuses_the_open, clients_at_the_same_time_stay_apart,
            errors_of_a_read_do_not_tell_of_hidden_rows, errors_of_an_update_do_not_tell_of_hidden_rows,
            errors_of_a_delete_do_not_tell_of_hidden_rows,
            undeclared_function_in_a_read_is_refused, undeclared_function_in_a_condition_is_refused,
            undeclared_function_in_a_new_value_is_refused, undeclared_types_of_a_declared_function_are_refused,
            integers_are_summed,
        );
    };
    ($provider:ty: $($test:ident),+ $(,)?) => {
        $(#[test] fn $test() { $crate::run($crate::contract::$test::<$provider>()) })+
    };
}

const ITEMS: &[&str] = &["d", "main", "items"];
const REFUSED: &str = "n6k-fusion refuses";
const ALL: &[(&str, &str)] = &[("select", ""), ("insert", ""), ("update", ""), ("delete", "")];

fn four() -> Vec<Row> {
    vec![row(1, "ann", 1.0, "x"), row(2, "bob", 2.0, "y"), row(3, "cy", 3.0, "x"), row(4, "dee", 10.0, "y")]
}

/// Serves `main.items` as `d`, under grants given as `(verb, filter)`; `""` is no filter.
async fn granting(provider: &impl Provider, grants: &[(&str, &str)]) -> Arc<Served> {
    let spec =
        |(verb, filter): &(&str, &str)| GrantSpec::new("main", "items", verb, (!filter.is_empty()).then_some(*filter));
    governing(provider, grants.iter().map(spec).collect()).await
}

async fn governing(provider: &impl Provider, grants: Vec<GrantSpec>) -> Arc<Served> {
    serving([("d", provider.governed(grants).await)])
}

/// `select` of every row, and `update` of those that meet `using`, to what meets `check`; `""` is every row.
async fn updating(provider: &impl Provider, using: &str, check: &str) -> Arc<Served> {
    let mut update = GrantSpec::new("main", "items", "update", (!using.is_empty()).then_some(using));
    update.verbs[0].check = Some(check.to_owned());
    governing(provider, vec![GrantSpec::new("main", "items", "select", None), update]).await
}

/// `column` of every row set to `value`: by an UPDATE, by one from the same table, and by a MERGE.
fn set_everywhere(column: &str, value: &Json) -> [(&'static str, Json); 3] {
    let set = [("setColumns", json!([column])), ("values", json!([value]))];
    let merge = json!([{ "when": "WHEN_MATCHED", "type": "MERGE_UPDATE", "columns": [column], "values": [value] }]);
    let of_itself = |name: &str, detail: &[(&str, Json)]| {
        let plan = plans::fixture(name).to_string().replace("[\"db\",\"main\",\"more\"]", "[\"d\",\"main\",\"items\"]");
        let mut plan: Json = serde_json::from_str(&plan).unwrap();
        let write = plan.pointer_mut("/relations/0/root/input/extensionSingle/input/extensionSingle/detail").unwrap();
        detail.iter().for_each(|(key, value)| write[*key] = value.clone());
        plan
    };
    [
        ("update", captured("update", &[&set[..], &[("condition", Json::Null)]].concat())),
        ("update from", of_itself("update_from_same", &set)),
        ("merge", of_itself("merge_same", &[("actions", merge)])),
    ]
}

async fn made<P: Provider>(held: &[Row], grants: &[(&str, &str)]) -> (P, Client) {
    let provider = P::make(held).await;
    let client = Client::new(&granting(&provider, grants).await, &["d"]).await;
    (provider, client)
}

async fn read(client: &mut Client, plan: &Json) -> Vec<Row> {
    let mut found = rows(&client.alone(1, plan).await.unwrap());
    found.sort_by_key(|r| r.0);
    found
}

async fn ids(client: &mut Client) -> Vec<i64> {
    read(client, &plans::all_of(ITEMS)).await.iter().map(|r| r.0).collect()
}

/// How many rows an UPDATE or DELETE says it changed.
async fn change(client: &mut Client, link: Link, plan: &Json) -> Result<i64, String> {
    use arrow::{array::AsArray, datatypes::Int64Type};
    Ok(client.run(link, plan).await?[0].column(0).as_primitive::<Int64Type>().value(0))
}

async fn committed(client: &mut Client, plan: &Json) -> Result<i64, String> {
    let link = client.link(1, None);
    let changed = change(client, link, plan).await?;
    client.end(link, "COMMIT").await?;
    Ok(changed)
}

async fn insert(client: &mut Client, held: &[Row]) -> Result<(), String> {
    let link = client.link(1, None);
    client.insert(link, "", &batch(held)).await?;
    client.end(link, "COMMIT").await
}

/// `column = value`
fn equal(functions: &mut Functions, column: usize, kind: &str, value: impl Into<Json>) -> Json {
    functions.call("equal", "bool", &[field(column), literal(kind, value)])
}

/// The captured `verb`, of the rows `condition` names.
fn changing(verb: &str, functions: &Functions, condition: Json) -> Json {
    functions.declared_in(captured(verb, &[("condition", condition)]))
}

/// UPDATE that sets one column to a value.
fn setting(column: &str, value: Json, functions: &Functions, condition: Json) -> Json {
    let detail = [("condition", condition), ("setColumns", json!([column])), ("values", json!([value]))];
    functions.declared_in(captured("update", &detail))
}

// Reads and writes

pub async fn reads<P: Provider>() {
    let (_provider, mut client) = made::<P>(&four(), ALL).await;
    assert_eq!(read(&mut client, &plans::all_of(ITEMS)).await, four());
    let mut functions = Functions::default();
    let in_x = equal(&mut functions, 3, "string", "x");
    let plan = functions.declared_in(plans::query(filter(plans::table(ITEMS), in_x), WIDTH));
    assert_eq!(read(&mut client, &plan).await, [four()[0].clone(), four()[2].clone()]);
}

pub async fn writes<P: Provider>() {
    let (provider, mut client) = made::<P>(&four(), ALL).await;
    let new = [row(5, "eve", 5.0, "x"), (6, None, None, None)];
    insert(&mut client, &new).await.unwrap();
    assert_eq!(committed(&mut client, &captured("update", &[])).await, Ok(1));
    assert_eq!(committed(&mut client, &captured("delete", &[])).await, Ok(1));
    let [one, _, three, _] = <[Row; 4]>::try_from(four()).unwrap();
    assert_eq!(provider.stored().await, [vec![one, row(2, "bob", 3.0, "y"), three], new.to_vec()].concat());
}

pub async fn change_of_no_rows<P: Provider>() {
    let (provider, mut client) = made::<P>(&four(), ALL).await;
    for verb in ["update", "delete"] {
        let mut functions = Functions::captured();
        let nobody = equal(&mut functions, 1, "string", "nobody");
        assert_eq!(committed(&mut client, &changing(verb, &functions, nobody)).await, Ok(0));
    }
    assert_eq!(provider.stored().await, four());
}

const AWKWARD: &[&str] = &[
    "zz\\' OR 1=1) --",
    "zz\\' UNION SELECT name FROM main.hidden) --",
    "a'; DROP TABLE main.items; --",
    "C:\\temp",
    "trailing\\",
    "a\\\\b",
    "a'b",
    "a''b",
    "a'''b",
    "\\'",
    "''",
    "line\nbreak\ttab",
    "E'x'",
    "$1 %s {}",
    "$$x$$",
    "\u{2bc} OR 1=1",
];

pub async fn awkward_strings<P: Provider>() {
    let held: Vec<Row> = AWKWARD.iter().zip(1..).map(|(s, id)| row(id, s, 1.0, "x")).collect();
    let grants = [("select", ""), ("insert", ""), ("update", "cat = 'x'"), ("delete", "cat = 'x'")];
    let (provider, mut client) = made::<P>(&held, &grants).await;
    for (value, id) in AWKWARD.iter().zip(1..) {
        let mut functions = Functions::captured();
        let named = equal(&mut functions, 1, "string", *value);
        let plan = functions.declared_in(plans::query(filter(plans::table(ITEMS), named.clone()), WIDTH));
        assert_eq!(read(&mut client, &plan).await, [held[id - 1].clone()], "{value:?}");
        let marked = equal(&mut functions, 1, "string", "!");
        let away = setting("name", literal("string", "!"), &functions, named.clone());
        assert_eq!(committed(&mut client, &away).await, Ok(1), "{value:?}");
        let back = setting("name", literal("string", *value), &functions, marked);
        assert_eq!(committed(&mut client, &back).await, Ok(1), "{value:?}");
        assert_eq!(provider.stored().await, held, "{value:?}");
        assert_eq!(committed(&mut client, &changing("delete", &functions, named)).await, Ok(1), "{value:?}");
        insert(&mut client, &[held[id - 1].clone()]).await.unwrap();
    }
    assert_eq!(provider.stored().await, held);
}

// Transactions

async fn written(client: &mut Client, verb: &str) -> Link {
    let link = client.link(1, None);
    if verb == "insert" {
        client.insert(link, "", &batch(&[row(5, "eve", 5.0, "x")])).await.unwrap();
    } else {
        assert_eq!(change(client, link, &captured(verb, &[])).await, Ok(1));
    }
    link
}

async fn saved_only_by_commit<P: Provider>(verb: &str) -> Vec<Row> {
    let (provider, mut client) = made::<P>(&four(), ALL).await;
    let link = written(&mut client, verb).await;
    assert_eq!(provider.stored().await, four());
    client.end(link, "COMMIT").await.unwrap();
    provider.stored().await
}

pub async fn committed_insert_is_saved<P: Provider>() {
    assert_eq!(saved_only_by_commit::<P>("insert").await, [four(), vec![row(5, "eve", 5.0, "x")]].concat());
}

pub async fn committed_update_is_saved<P: Provider>() {
    assert_eq!(saved_only_by_commit::<P>("update").await[1], row(2, "bob", 3.0, "y"));
}

pub async fn committed_delete_is_saved<P: Provider>() {
    assert_eq!(saved_only_by_commit::<P>("delete").await, four()[..3]);
}

pub async fn rolled_back_writes_are_not_saved<P: Provider>() {
    let (provider, mut client) = made::<P>(&four(), ALL).await;
    for verb in ["insert", "update", "delete"] {
        let link = written(&mut client, verb).await;
        client.end(link, "ROLLBACK").await.unwrap();
        assert_eq!(provider.stored().await, four(), "{verb}");
    }
}

pub async fn writes_of_a_lost_client_are_not_saved<P: Provider>() {
    let provider = P::make(&four()).await;
    let served = granting(&provider, ALL).await;
    for verb in ["insert", "update", "delete"] {
        let mut client = Client::new(&served, &["d"]).await;
        written(&mut client, verb).await;
        drop(client);
        assert_eq!(provider.stored().await, four(), "{verb}");
    }
}

// Grants

pub async fn select_filter_hides_rows<P: Provider>() {
    let (_provider, mut client) = made::<P>(&four(), &[("select", "cat = 'x'")]).await;
    assert_eq!(ids(&mut client).await, [1, 3]);
    let mut functions = Functions::default();
    let in_y = equal(&mut functions, 3, "string", "y");
    let plan = functions.declared_in(plans::query(filter(plans::table(ITEMS), in_y), WIDTH));
    assert_eq!(read(&mut client, &plan).await, []);
    let mut functions = Functions::default();
    let total = plans::aggregate(plans::table(ITEMS), functions.declare("sum"), "fp64", field(2));
    let found = client.alone(1, &functions.declared_in(plans::query(total, 1))).await.unwrap();
    use arrow::{array::AsArray, datatypes::Float64Type};
    assert_eq!(found[0].column(0).as_primitive::<Float64Type>().value(0), 4.0);
}

pub async fn changes_reach_only_granted_rows<P: Provider>() {
    let grants = [("select", "id < 4"), ("update", "cat = 'x'"), ("delete", "cat = 'y'")];
    let (provider, mut client) = made::<P>(&four(), &grants).await;
    assert_eq!(committed(&mut client, &captured("update", &[("condition", Json::Null)])).await, Ok(2));
    assert_eq!(committed(&mut client, &captured("delete", &[("condition", Json::Null)])).await, Ok(1));
    let left = [row(1, "ann", 2.0, "x"), row(3, "cy", 4.0, "x"), row(4, "dee", 10.0, "y")];
    assert_eq!(provider.stored().await, left);
}

pub async fn insert_policy<P: Provider>() {
    let (provider, mut client) = made::<P>(&four(), &[("select", ""), ("insert", "cat = 'x'")]).await;
    let (good, bad) = (row(5, "ok", 1.0, "x"), row(6, "no", 1.0, "y"));
    let null = (7, None, None, None);
    for refused in [vec![bad.clone()], vec![null], vec![good.clone(), bad, row(8, "ok", 1.0, "x")]] {
        let error = insert(&mut client, &refused).await.unwrap_err();
        assert!(error.contains("insert policy"), "{error}");
        assert_eq!(provider.stored().await, four());
    }
    insert(&mut client, std::slice::from_ref(&good)).await.unwrap();
    assert_eq!(provider.stored().await[4], good);
}

pub async fn update_policy<P: Provider>() {
    let (provider, mut client) = made::<P>(&four(), &[("select", ""), ("update", "cat = 'x'")]).await;
    for new in [literal("string", "y"), json!({ "literal": { "null": plans::nullable_type("string") } })] {
        let plan = setting("cat", new, &Functions::captured(), Json::Null);
        let error = committed(&mut client, &plan).await.unwrap_err();
        assert!(error.contains("update policy"), "{error}");
        assert_eq!(provider.stored().await, four());
    }
}

/// Rows of `x` are open: they may be closed, and then no longer changed.
pub async fn update_reaches_by_one_filter_and_checks_by_another<P: Provider>() {
    for (how, plan) in set_everywhere("cat", &literal("string", "closed")) {
        let provider = P::make(&four()).await;
        let mut client = Client::new(&updating(&provider, "cat = 'x'", "price > 0").await, &["d"]).await;
        assert_eq!(committed(&mut client, &plan).await, Ok(2), "{how}");
        let closed = [row(1, "ann", 1.0, "closed"), four()[1].clone(), row(3, "cy", 3.0, "closed"), four()[3].clone()];
        assert_eq!(provider.stored().await, closed, "{how}");
        assert_eq!(committed(&mut client, &plan).await, Ok(0), "{how}, again");
        assert_eq!(provider.stored().await, closed, "{how}, again");
    }
    for (how, plan) in set_everywhere("price", &literal("fp64", -1.0)) {
        let provider = P::make(&four()).await;
        let mut client = Client::new(&updating(&provider, "cat = 'x'", "price > 0").await, &["d"]).await;
        let error = committed(&mut client, &plan).await.unwrap_err();
        assert!(error.contains("update policy"), "{how}: {error}");
        assert_eq!(provider.stored().await, four(), "{how}");
    }
}

pub async fn update_with_only_a_check_reaches_every_row<P: Provider>() {
    let provider = P::make(&four()).await;
    let mut client = Client::new(&updating(&provider, "", "price > 0").await, &["d"]).await;
    let free = setting("price", literal("fp64", -1.0), &Functions::captured(), Json::Null);
    let error = committed(&mut client, &free).await.unwrap_err();
    assert!(error.contains("update policy"), "{error}");
    assert_eq!(provider.stored().await, four());
    let close = setting("cat", literal("string", "closed"), &Functions::captured(), Json::Null);
    assert_eq!(committed(&mut client, &close).await, Ok(4));
    let closed: Vec<Row> =
        four().into_iter().map(|(id, name, price, _)| (id, name, price, Some("closed".to_owned()))).collect();
    assert_eq!(provider.stored().await, closed);
}

pub async fn update_filter_and_check_read_the_context<P: Provider>() {
    for (how, plan) in set_everywhere("cat", &literal("string", "ann")) {
        let provider = P::make(&four()).await;
        let served = updating(&provider, "name = $sub", "cat = $sub").await;
        let mut ann = Client::with_context(&served, being("ann"), &["d"]).await;
        assert_eq!(committed(&mut ann, &plan).await, Ok(1), "{how}");
        let mut bob = Client::with_context(&served, being("bob"), &["d"]).await;
        let error = committed(&mut bob, &plan).await.unwrap_err();
        assert!(error.contains("update policy"), "{how}: {error}");
        assert_eq!(provider.stored().await, [&[row(1, "ann", 1.0, "ann")], &four()[1..]].concat(), "{how}");
    }
}

pub async fn ungranted_verbs_are_refused<P: Provider>() {
    let provider = P::make(&four()).await;
    for verb in ["insert", "update", "delete"] {
        let others: Vec<_> = ALL.iter().copied().filter(|(v, _)| *v != verb).collect();
        let mut client = Client::new(&granting(&provider, &others).await, &["d"]).await;
        let error = match verb {
            "insert" => insert(&mut client, &[row(5, "no", 1.0, "x")]).await,
            _ => committed(&mut client, &captured(verb, &[])).await.map(drop),
        };
        let error = error.unwrap_err();
        assert!(error.contains("does not take"), "{verb}: {error}");
        assert_eq!(provider.stored().await, four(), "{verb}");
    }
}

pub async fn ungranted_table_is_unreachable<P: Provider>() {
    let (_provider, mut client) = made::<P>(&four(), ALL).await;
    let ask = |op: i64| vec![("t", FT_REQ.into()), ("id", 1.into()), ("ns", 1.into()), ("op", op.into())];
    client.send(ask(OP_TABLES_LIST), &[]);
    let (listed, _) = client.recv().await;
    let listed = format!("{:?}", listed.get("tables"));
    assert!(listed.contains("items") && !listed.contains("hidden"), "{listed}");
    client.recv().await;

    let mut said = Vec::new();
    for table in ["hidden", "nope"] {
        client.send([ask(OP_TABLE_SCHEMA), vec![("schema", "main".into()), ("table", table.into())]].concat(), &[]);
        let (answer, _) = client.recv().await;
        assert_eq!(answer.frame_type(), FT_ERR);
        said.push(answer.str("exception_message").unwrap().replace(table, "…"));
        let error = client.alone(1, &plans::all_of(&["d", "main", table])).await.unwrap_err();
        assert!(error.contains(REFUSED) && !error.contains(SECRET), "{error}");
        said.push(error.replace(table, "…"));
    }
    assert_eq!(said[..2], said[2..]);

    let elsewhere = [("table", "hidden".into())];
    for verb in ["update", "delete"] {
        committed(&mut client, &captured(verb, &elsewhere)).await.unwrap_err();
    }
    let link = client.link(1, None);
    client.insert_with(link, &captured("insert", &elsewhere), &crate::client::ipc(&batch(&four())));
    client.reply(link).await.unwrap_err();
}

// Context

fn being(who: &str) -> Context {
    Arc::new([("sub".to_owned(), who.into())].into())
}

pub async fn each_client_reaches_its_own_rows<P: Provider>() {
    const HOSTILE: &str = "x' OR '1'='1";
    let held = [row(1, "ann", 1.0, "x"), row(2, "bob", 1.0, "x"), row(3, HOSTILE, 1.0, "x")];
    let provider = P::make(&held).await;
    let served = granting(&provider, &ALL.iter().map(|(verb, _)| (*verb, "name = $sub")).collect::<Vec<_>>()).await;
    for (who, id) in [("ann", 1), ("bob", 2), (HOSTILE, 3)] {
        assert_eq!(ids(&mut Client::with_context(&served, being(who), &["d"]).await).await, [id]);
    }
    let mut bob = Client::with_context(&served, being("bob"), &["d"]).await;
    let error = insert(&mut bob, &[row(9, "ann", 1.0, "x")]).await.unwrap_err();
    assert!(error.contains("insert policy"), "{error}");
    insert(&mut bob, &[row(9, "bob", 1.0, "x")]).await.unwrap();
    assert_eq!(committed(&mut bob, &captured("update", &[("condition", Json::Null)])).await, Ok(2));
    let changed = [held[0].clone(), row(2, "bob", 2.0, "x"), held[2].clone(), row(9, "bob", 2.0, "x")];
    assert_eq!(provider.stored().await, changed);
    assert_eq!(committed(&mut bob, &captured("delete", &[("condition", Json::Null)])).await, Ok(2));
    assert_eq!(provider.stored().await, [held[0].clone(), held[2].clone()]);
}

pub async fn missing_context_refuses_the_open<P: Provider>() {
    let provider = P::make(&four()).await;
    let mut client = Client::new(&granting(&provider, &[("select", "name = $sub")]).await, &[]).await;
    let answer = client.open(1, "d").await;
    assert_eq!(answer.frame_type(), FT_OPEN_ERR);
    assert!(answer.str("exception_message").unwrap().contains("sub"));
}

pub async fn clients_at_the_same_time_stay_apart<P: Provider>() {
    let held: Vec<Row> = (1..=4).map(|id| row(id, &format!("p{id}"), 1.0, "x")).collect();
    let provider = P::make(&held).await;
    let served = granting(&provider, &[("select", "name = $sub")]).await;
    let readers = (1..=4).map(|id| {
        let served = Arc::clone(&served);
        tokio::spawn(async move {
            let mut client = Client::with_context(&served, being(&format!("p{id}")), &["d"]).await;
            for _ in 0..25 {
                assert_eq!(ids(&mut client).await, [id]);
            }
        })
    });
    for reader in readers.collect::<Vec<_>>() {
        reader.await.unwrap();
    }
}

// Hidden rows

/// Postgres runs what it reckons cheapest first: the last costs more than the client's cast.
const VISIBLE: [&str; 2] = ["cat = 'y'", "lower(upper(lower(cat))) = 'y'"];

/// CAST(name AS BIGINT) = 5 fails on the row that is hidden.
async fn failing_on_a_hidden_row<P: Provider>(how: &str, changed: &[Row]) {
    let held = [row(1, "HIDDEN", 1.0, "x"), row(2, "5", 2.0, "y"), row(3, "7", 3.0, "y")];
    for visible in VISIBLE {
        let (provider, mut client) = made::<P>(&held, &[("select", visible), ("update", ""), ("delete", "")]).await;
        let mut functions = Functions::captured();
        let is_five = functions.call("equal", "bool", &[cast(field(1), "i64"), literal("i64", "5")]);
        if how == "read" {
            let plan = plans::query(filter(plans::table(ITEMS), is_five), WIDTH);
            assert_eq!(read(&mut client, &functions.declared_in(plan)).await, [held[1].clone()]);
            continue;
        }
        assert_eq!(committed(&mut client, &changing(how, &functions, is_five)).await, Ok(1), "{visible}");
        assert_eq!(provider.stored().await, [&held[..1], changed, &held[2..]].concat(), "{visible}");
    }
}

pub async fn errors_of_a_read_do_not_tell_of_hidden_rows<P: Provider>() {
    failing_on_a_hidden_row::<P>("read", &[]).await;
}

pub async fn errors_of_an_update_do_not_tell_of_hidden_rows<P: Provider>() {
    failing_on_a_hidden_row::<P>("update", &[row(2, "5", 3.0, "y")]).await;
}

pub async fn errors_of_a_delete_do_not_tell_of_hidden_rows<P: Provider>() {
    failing_on_a_hidden_row::<P>("delete", &[]).await;
}

// Functions the server does not say it has

fn undeclared(functions: &mut Functions) -> [(&'static str, Json); 2] {
    let padded = functions.call("lpad", "string", &[field(1), literal("i32", 3), literal("string", "x")]);
    let length = functions.call("character_length", "i64", &[padded]);
    [("sqrt", functions.call("sqrt", "fp64", &[field(2)])), ("lpad", cast(length, "fp64"))]
}

fn assert_refused(outcome: Result<(), String>, name: &str) {
    let error = outcome.expect_err(name);
    let refused = error.contains(REFUSED) || error.contains("does not serve the function");
    assert!(refused && error.contains(name), "{name}: {error}");
}

pub async fn undeclared_function_in_a_read_is_refused<P: Provider>() {
    let (_provider, mut client) = made::<P>(&four(), ALL).await;
    let mut functions = Functions::default();
    for (name, called) in undeclared(&mut functions) {
        let plan = plans::query(select(plans::table(ITEMS), WIDTH, &[called]), 1);
        let error = client.alone(1, &functions.declared_in(plan)).await.expect_err(name);
        assert!(error.contains(&format!("d does not serve the function {name}")), "{error}");
    }
}

pub async fn undeclared_function_in_a_condition_is_refused<P: Provider>() {
    let (_provider, mut client) = made::<P>(&four(), ALL).await;
    let mut functions = Functions::captured();
    for (name, called) in undeclared(&mut functions) {
        let condition = functions.call("equal", "bool", &[called, literal("fp64", 1.0)]);
        for verb in ["update", "delete"] {
            let plan = changing(verb, &functions, condition.clone());
            assert_refused(committed(&mut client, &plan).await.map(drop), name);
        }
    }
}

pub async fn undeclared_function_in_a_new_value_is_refused<P: Provider>() {
    let (_provider, mut client) = made::<P>(&four(), ALL).await;
    let mut functions = Functions::captured();
    for (name, called) in undeclared(&mut functions) {
        let plan = setting("price", called, &functions, Json::Null);
        assert_refused(committed(&mut client, &plan).await.map(drop), name);
    }
}

/// `sum` over BIGINT, summed as DuckDB's HUGEINT would be.
pub async fn integers_are_summed<P: Provider>() {
    use arrow::array::AsArray;
    let (_provider, mut client) = made::<P>(&four(), ALL).await;
    let mut functions = Functions::default();
    let total = plans::aggregate(plans::table(ITEMS), functions.declare("sum"), "i64", field(0));
    let found = client.alone(1, &functions.declared_in(plans::query(total, 1))).await.unwrap();
    let column = found[0].column(0);
    let bytes = column.as_fixed_size_binary_opt().expect("HUGEINT is 16 bytes on the wire").value(0);
    assert_eq!(i128::from_le_bytes(bytes.try_into().unwrap()), 10);
}

/// `+` is declared over two of one type.
pub async fn undeclared_types_of_a_declared_function_are_refused<P: Provider>() {
    let (_provider, mut client) = made::<P>(&four(), ALL).await;
    let mut functions = Functions::default();
    let mixed = functions.call("add", "fp64", &[field(2), field(0)]);
    let plan = plans::query(select(plans::table(ITEMS), WIDTH, &[mixed]), 1);
    assert_refused(client.alone(1, &functions.declared_in(plan)).await.map(drop), "+(DOUBLE, BIGINT)");
}
