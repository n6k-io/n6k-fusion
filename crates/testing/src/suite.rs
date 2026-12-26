//! What every `n6k_fusion_protocol::provider::Provider` does, asked of it directly. `provider_suite!(M)` makes a test of
//! each, for the provider `M` makes.

use std::sync::Arc;

use arrow::array::RecordBatch;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_protocol::provider::{
    Change, Context, Error, ErrorKind, GrantSpec, Provider, Rows, Source, Supports, Write, Written,
};
use n6k_fusion_protocol::substrait::proto::Plan;
use serde_json::{Value as Json, json};

use crate::memory::{Row, batch, row, rows};
use crate::plans::{Functions, WIDTH, cast, field, filter, literal, table};

pub trait Makes {
    /// How a plan names `main.items`.
    const ITEMS: &[&str];
    /// Holds `rows` in `main.items`, under `grants`. One is let go of before another is made.
    fn make(rows: &[Row], grants: Vec<GrantSpec>) -> impl Future<Output = Arc<dyn Provider>> + Send;
}

#[macro_export]
macro_rules! provider_suite {
    ($makes:ty) => {
        $crate::provider_suite!($makes:
            nothing_is_there_until_it_is_granted, reads_what_is_granted, a_transaction_reads_again,
            grant_reads_the_context, context_that_lacks_a_name_is_not_bound, errors_do_not_tell_of_hidden_rows,
            answers_each_item_it_is_asked, committed_write_is_saved, rolled_back_write_is_not_saved,
            write_not_granted_is_refused, write_reaches_only_granted_rows, a_source_of_its_own_is_read_by_it,
        );
    };
    ($makes:ty: $($test:ident),+ $(,)?) => {
        $(#[test] fn $test() { $crate::run($crate::suite::$test::<$makes>()) })+
    };
}

fn held() -> Vec<Row> {
    vec![row(1, "ann", 1.0, "x"), row(2, "5", 2.0, "y"), row(3, "cy", 3.0, "x")]
}

fn select(filter: Option<&str>) -> Vec<GrantSpec> {
    vec![GrantSpec::new("main", "items", "select", filter)]
}

/// `relation`, of `width` columns, as a plan in process.
pub fn plan(relation: Json, width: usize, functions: &Functions) -> Plan {
    let names: Vec<String> = (0..width).map(|i| format!("c{i}")).collect();
    let plan = json!({ "relations": [{ "root": { "names": names, "input": relation } }] });
    serde_json::from_value(functions.declared_in(plan)).unwrap()
}

fn all<M: Makes>() -> Plan {
    plan(table(M::ITEMS), WIDTH, &Functions::default())
}

pub async fn read(provider: &dyn Provider, plan: Plan) -> Result<Vec<Row>, Error> {
    let mut transaction = provider.begin(true).await?;
    let batches: Vec<RecordBatch> = transaction.read(plan).await?.batches.try_collect().await?;
    let mut found = rows(&batches);
    found.sort_by_key(|row| row.0);
    Ok(found)
}

pub async fn nothing_is_there_until_it_is_granted<M: Makes>() {
    let provider = M::make(&held(), Vec::new()).await;
    assert!(provider.tables().is_empty());
    assert_eq!(read(&*provider, all::<M>()).await.unwrap_err().kind, ErrorKind::Permission);
}

pub async fn reads_what_is_granted<M: Makes>() {
    let provider = M::make(&held(), select(None)).await;
    let names: Vec<String> = provider.tables().into_iter().map(|table| table.name).collect();
    assert_eq!(names, ["items"]);
    assert_eq!(read(&*provider, all::<M>()).await.unwrap(), held());
    drop(provider);
    let provider = M::make(&held(), select(Some("cat = 'x'"))).await;
    assert_eq!(read(&*provider, all::<M>()).await.unwrap(), [held()[0].clone(), held()[2].clone()]);
}

pub async fn a_transaction_reads_again<M: Makes>() {
    let provider = M::make(&held(), select(None)).await;
    let mut transaction = provider.begin(false).await.unwrap();
    // The rows of both are there to be read at once.
    let (first, second) = (transaction.read(all::<M>()).await.unwrap(), transaction.read(all::<M>()).await.unwrap());
    for read in [second, first] {
        let batches: Vec<RecordBatch> = read.batches.try_collect().await.unwrap();
        assert_eq!(rows(&batches).len(), 3);
    }
    transaction.commit().await.unwrap();
    provider.begin(false).await.unwrap().rollback().await;
}

pub async fn grant_reads_the_context<M: Makes>() {
    let provider = M::make(&held(), select(Some("name = $sub"))).await;
    let ann = provider.bind(&Context::from([("sub".to_owned(), "ann".into())])).unwrap().unwrap();
    assert_eq!(read(&*ann, all::<M>()).await.unwrap(), [held()[0].clone()]);
    assert_eq!(read(&*provider, all::<M>()).await.unwrap_err().kind, ErrorKind::Permission);
}

pub async fn context_that_lacks_a_name_is_not_bound<M: Makes>() {
    let provider = M::make(&held(), select(Some("name = $sub"))).await;
    let unbound = provider.bind(&Context::new()).map(drop).unwrap_err();
    assert!(unbound.told.contains("sub") && !unbound.told.contains("name ="), "{}", unbound.told);
}

/// `CAST(name AS BIGINT)` fails on `ann` and `cy`, which the grant hides.
pub async fn errors_do_not_tell_of_hidden_rows<M: Makes>() {
    let mut functions = Functions::default();
    let is_five = functions.call("equal", "bool", &[cast(field(1), "i64"), literal("i64", "5")]);
    let failing = || plan(filter(table(M::ITEMS), is_five.clone()), WIDTH, &functions);
    let provider = M::make(&held(), select(Some("cat = 'y'"))).await;
    assert_eq!(read(&*provider, failing()).await.unwrap(), [held()[1].clone()]);
    drop(provider);
    let provider = M::make(&held(), select(None)).await;
    read(&*provider, failing()).await.unwrap_err();
}

fn all_verbs(filter: Option<&str>) -> Vec<GrantSpec> {
    let verbs = ["select", "insert", "update", "delete"];
    verbs.map(|verb| GrantSpec::new("main", "items", verb, filter)).into()
}

/// How a write names what `ITEMS` does.
fn catalog<M: Makes>() -> Option<String> {
    (M::ITEMS.len() == 3).then(|| M::ITEMS[0].to_owned())
}

/// The write `detail` says, of `main.items`.
pub fn change<M: Makes>(detail: Json, functions: &Functions, source: Option<Source>) -> Change {
    let mut write: Write = serde_json::from_value(detail).unwrap();
    (write.catalog, write.schema, write.table) = (catalog::<M>(), "main".to_owned(), "items".to_owned());
    write.target_columns = COLUMNS.map(str::to_owned).into();
    let declared = plan(table(M::ITEMS), WIDTH, functions).extensions;
    Change { write, declared, source, continues: false, more: false }
}

pub const COLUMNS: [&str; 4] = ["id", "name", "price", "cat"];

pub fn insert<M: Makes>(new: &[Row]) -> Change {
    let new = batch(new);
    let source = Rows { schema: new.schema(), batches: futures::stream::iter([Ok(new)]).boxed() };
    let detail = json!({ "verb": 1, "setColumns": COLUMNS, "sourceWidth": WIDTH });
    change::<M>(detail, &Functions::default(), Some(Source::Rows(source)))
}

fn delete<M: Makes>() -> Change {
    change::<M>(json!({ "verb": 3 }), &Functions::default(), None)
}

fn count(written: Written) -> u64 {
    match written {
        Written::Count(count) => count,
        Written::Rows(_) => panic!("rows in place of a count"),
    }
}

pub async fn committed_write_is_saved<M: Makes>() {
    let provider = M::make(&held(), all_verbs(None)).await;
    for (change, written, left) in [(insert::<M>(&[row(9, "new", 9.0, "x")]), 1, 4), (delete::<M>(), 4, 0)] {
        let mut transaction = provider.begin(false).await.unwrap();
        assert_eq!(count(transaction.write(change).await.unwrap()), written);
        transaction.commit().await.unwrap();
        assert_eq!(read(&*provider, all::<M>()).await.unwrap().len(), left);
    }
}

pub async fn rolled_back_write_is_not_saved<M: Makes>() {
    let provider = M::make(&held(), all_verbs(None)).await;
    let mut transaction = provider.begin(false).await.unwrap();
    transaction.write(delete::<M>()).await.unwrap();
    transaction.rollback().await;
    assert_eq!(read(&*provider, all::<M>()).await.unwrap(), held());
}

pub async fn write_not_granted_is_refused<M: Makes>() {
    let provider = M::make(&held(), select(None)).await;
    for change in [insert::<M>(&[row(9, "new", 9.0, "x")]), delete::<M>()] {
        let mut transaction = provider.begin(false).await.unwrap();
        let refused = transaction.write(change).await.map(drop).unwrap_err();
        assert_eq!(refused.kind, ErrorKind::Permission, "{refused}");
    }
}

pub async fn write_reaches_only_granted_rows<M: Makes>() {
    let provider = M::make(&held(), all_verbs(Some("cat = 'x'"))).await;
    let mut transaction = provider.begin(false).await.unwrap();
    assert_eq!(count(transaction.write(delete::<M>()).await.unwrap()), 2);
    transaction.rollback().await;
    let mut transaction = provider.begin(false).await.unwrap();
    let refused = transaction.write(insert::<M>(&[row(9, "new", 9.0, "y")])).await.map(drop).unwrap_err();
    assert_eq!(refused.kind, ErrorKind::Permission, "{refused}");
}

/// `UPDATE items SET price = s.price + 1 FROM items s WHERE items.id = s.id`
pub async fn a_source_of_its_own_is_read_by_it<M: Makes>() {
    let provider = M::make(&held(), all_verbs(None)).await;
    let mut functions = Functions::default();
    let same = functions.call("equal", "bool", &[field(0), field(WIDTH)]);
    let more = functions.call("add", "fp64", &[field(WIDTH + 2), literal("fp64", 1.0)]);
    let detail = json!({
        "verb": 2, "sourceWidth": WIDTH, "condition": same, "setColumns": ["price"], "values": [more]
    });
    let source = serde_json::from_value(table(M::ITEMS)).unwrap();
    let change = change::<M>(detail, &functions, Some(Source::Plan(Box::new(source))));
    let mut transaction = provider.begin(false).await.unwrap();
    assert_eq!(count(transaction.write(change).await.unwrap()), 3);
    transaction.commit().await.unwrap();
    let prices: Vec<Option<f64>> = read(&*provider, all::<M>()).await.unwrap().into_iter().map(|row| row.2).collect();
    assert_eq!(prices, [Some(2.0), Some(3.0), Some(4.0)]);
}

pub async fn answers_each_item_it_is_asked<M: Makes>() {
    let provider = M::make(&held(), select(None)).await;
    let each = |items: &[&str]| items.iter().map(|item| (*item).to_owned()).collect();
    let asked = Supports {
        relations: each(&["no_such_relation", "read"]),
        functions: each(&["equal", "no_such_function"]),
        types: each(&["BIGINT", "NO_SUCH_TYPE"]),
    };
    let supported = provider.supports(&asked).await;
    assert_eq!(supported.relations, [false, true]);
    assert_eq!(supported.functions, [true, false]);
    assert_eq!(supported.types, [true, false]);
}
