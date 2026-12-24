//! A MERGE, and what RETURNING answers, under grants.

use arrow::array::{AsArray, RecordBatch};
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_protocol::provider::{Change, Error, ErrorKind, GrantSpec, Provider as _, Rows, Source, Written};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Row, batch, row, rows};
use n6k_fusion_testing::plans::{Functions, WIDTH, field, literal};
use n6k_fusion_testing::suite::{COLUMNS, change};
use n6k_fusion_testing::{plans, run};
use serde_json::{Value as Json, json};

use crate::upstream::{InPostgres, Made};

fn held() -> Vec<Row> {
    vec![row(1, "a", 1.0, "x"), row(2, "b", 2.0, "y"), row(3, "c", 3.0, "x"), row(4, "d", 4.0, "x")]
}

fn given(rows: &[Row]) -> Option<Source> {
    let batch = batch(rows);
    Some(Source::Rows(Rows { schema: batch.schema(), batches: futures::stream::iter([Ok(batch)]).boxed() }))
}

/// `detail`, by the source's id, with every column of the row back.
fn merge(functions: &mut Functions, actions: Json, source: Option<Source>, returning: bool) -> Change {
    let on = functions.call("equal", "bool", &[field(0), field(WIDTH)]);
    let returning: &[&str] = if returning { &COLUMNS } else { &[] };
    let detail = json!({
        "merge": true, "sourceWidth": WIDTH, "condition": on, "actions": actions, "returning": returning
    });
    change::<Made>(detail, functions, source)
}

/// Takes a source's price; without one, deletes; a new one is inserted.
fn actions() -> Json {
    let new: Vec<Json> = (WIDTH..2 * WIDTH).map(field).collect();
    json!([
        { "when": "WHEN_MATCHED", "type": "MERGE_UPDATE", "columns": ["price"], "values": [field(WIDTH + 2)] },
        { "when": "WHEN_NOT_MATCHED_BY_TARGET", "type": "MERGE_INSERT", "columns": COLUMNS, "values": new },
        { "when": "WHEN_NOT_MATCHED_BY_SOURCE", "type": "MERGE_DELETE" },
    ])
}

fn grants(of: [(&str, Option<&str>); 4]) -> Vec<GrantSpec> {
    of.map(|(verb, filter)| GrantSpec::new("main", "items", verb, filter)).into()
}

async fn all(written: Written) -> (Vec<Row>, Vec<String>) {
    let Written::Rows(answered) = written else { panic!("a count") };
    let batches: Vec<RecordBatch> = answered.batches.try_collect().await.unwrap();
    let mut done = Vec::new();
    for batch in &batches {
        if let Some(action) = batch.columns().get(WIDTH) {
            done.extend(action.as_string::<i32>().iter().map(|of| of.unwrap().to_owned()));
        }
    }
    (rows(&batches), done)
}

/// In a transaction of its own, which it commits.
async fn written(postgres: &InPostgres, change: Change) -> Result<Written, Error> {
    let mut transaction = postgres.served.begin(false).await?;
    let written = transaction.write(change).await?;
    transaction.commit().await?;
    Ok(written)
}

#[test]
fn does_each_clause_to_the_rows_it_may() {
    run(async {
        let source = [row(1, "s", 10.0, "x"), row(2, "s", 20.0, "x"), row(9, "new", 9.0, "x")];
        for (grants, left, answered) in [
            (
                grants([("select", None), ("insert", None), ("update", None), ("delete", None)]),
                vec![row(1, "a", 10.0, "x"), row(2, "b", 20.0, "y"), row(9, "new", 9.0, "x")],
                vec![(1, "UPDATE"), (2, "UPDATE"), (3, "DELETE"), (4, "DELETE"), (9, "INSERT")],
            ),
            // Of `y`, it may see nothing; of `x`, it may change what is below 3, and delete what is below 4.
            (
                grants([
                    ("select", Some("cat = 'x'")),
                    ("insert", Some("name = 'new'")),
                    ("update", Some("price < 3 OR price > 5")),
                    ("delete", Some("id < 4")),
                ]),
                vec![row(1, "a", 10.0, "x"), row(2, "b", 2.0, "y"), row(4, "d", 4.0, "x"), row(9, "new", 9.0, "x")],
                vec![(1, "UPDATE"), (3, "DELETE"), (9, "INSERT")],
            ),
        ] {
            for returning in [false, true] {
                let postgres = InPostgres::make(&held()).await;
                assert_eq!(postgres.served.set_grants(grants.clone()).await.unwrap(), []);
                // What it may not see is there all the same, and would be a second of its key.
                let source = if left.len() == 4 { [&source[..1], &source[2..]].concat() } else { source.to_vec() };
                let change = merge(&mut Functions::default(), actions(), given(&source), returning);
                match written(&postgres, change).await.unwrap() {
                    Written::Count(count) => assert_eq!(count, answered.len() as u64),
                    back => {
                        let (rows, done) = all(back).await;
                        let mut back: Vec<_> =
                            rows.iter().map(|row| row.0).zip(done.iter().map(String::as_str)).collect();
                        back.sort_unstable();
                        assert_eq!(back, answered);
                    }
                }
                assert_eq!(postgres.stored().await, left);
            }
        }
    });
}

#[test]
fn row_met_twice_is_an_error() {
    run(async {
        let postgres = InPostgres::make(&held()).await;
        for returning in [false, true] {
            let source = given(&[row(1, "s", 10.0, "x"), row(1, "s", 20.0, "x")]);
            let change = merge(&mut Functions::default(), actions(), source, returning);
            let error = written(&postgres, change).await.map(drop).unwrap_err();
            assert!(error.message.contains("change a row twice"), "{error}");
        }
        assert_eq!(postgres.stored().await, held());
    });
}

#[test]
fn new_rows_keep_to_their_checks() {
    run(async {
        let open = [("select", None), ("insert", None), ("update", None), ("delete", None)];
        for (verb, filter) in [("insert", "id < 9"), ("update", "price < 10")] {
            let postgres = InPostgres::make(&held()).await;
            let mut grants = grants(open);
            let spec = &mut grants.iter_mut().find(|spec| spec.verbs[0].verb == verb).unwrap().verbs[0];
            spec.check = Some(filter.to_owned());
            assert_eq!(postgres.served.set_grants(grants).await.unwrap(), []);
            for returning in [false, true] {
                let source = given(&[row(1, "s", 10.0, "x"), row(9, "new", 9.0, "x")]);
                let change = merge(&mut Functions::default(), actions(), source, returning);
                let error = written(&postgres, change).await.map(drop).unwrap_err();
                assert_eq!(error.kind, ErrorKind::Permission);
                assert!(error.message.contains(&format!("{verb} policy")), "{error}");
            }
            assert_eq!(postgres.stored().await, held());
        }
    });
}

/// A condition of a clause fails on a row the client may not see.
#[test]
fn error_does_not_tell_of_a_hidden_row() {
    run(async {
        let held = [row(1, "HIDDEN", 1.0, "x"), row(2, "5", 2.0, "y")];
        let postgres = InPostgres::make(&held).await;
        let visible = grants([("select", Some("cat = 'y'")), ("insert", None), ("update", None), ("delete", None)]);
        assert_eq!(postgres.served.set_grants(visible).await.unwrap(), []);
        let mut functions = Functions::default();
        let is_five = functions.call("equal", "bool", &[plans::cast(field(1), "i64"), literal("i64", "5")]);
        for (when, source) in [("WHEN_MATCHED", 2), ("WHEN_NOT_MATCHED_BY_SOURCE", 7)] {
            let actions = json!([{
                "when": when, "type": "MERGE_UPDATE", "condition": is_five, "columns": ["price"],
                "values": [literal("fp64", 7.0)]
            }]);
            let source = given(&[row(1, "s", 1.0, "x"), row(source, "s", 1.0, "x")]);
            let change = merge(&mut functions, actions, source, false);
            assert!(matches!(written(&postgres, change).await.unwrap(), Written::Count(1)), "{when}");
            assert_eq!(postgres.stored().await, [held[0].clone(), row(2, "5", 7.0, "y")], "{when}");
        }
    });
}

#[test]
fn returning_answers_with_whole_rows() {
    run(async {
        let postgres = InPostgres::make(&held()).await;
        let seen = grants([("select", Some("cat = 'x'")), ("insert", None), ("update", None), ("delete", None)]);
        assert_eq!(postgres.served.set_grants(seen).await.unwrap(), []);
        let mut functions = Functions::default();
        let is_one = functions.call("lt", "bool", &[field(0), literal("i64", "3")]);
        let returned = |mut detail: Json, functions: &Functions, source| {
            detail["returning"] = json!(COLUMNS);
            change::<Made>(detail, functions, source)
        };
        let update =
            json!({ "verb": 2, "condition": is_one, "setColumns": ["price"], "values": [literal("fp64", 5.0)] });
        let (rows, _) = all(written(&postgres, returned(update, &functions, None)).await.unwrap()).await;
        assert_eq!(rows, [row(1, "a", 5.0, "x")]);
        let insert = json!({ "verb": 1, "setColumns": COLUMNS, "sourceWidth": WIDTH });
        let new = row(8, "h", 8.0, "x");
        let into = returned(insert.clone(), &functions, given(std::slice::from_ref(&new)));
        assert_eq!(all(written(&postgres, into).await.unwrap()).await.0, [new]);
        let gone = json!({ "verb": 3, "condition": functions.call("equal", "bool", &[field(0), literal("i64", "3")]) });
        assert_eq!(
            all(written(&postgres, returned(gone, &functions, None)).await.unwrap()).await.0,
            [held()[2].clone()]
        );

        // One it may write, and not see.
        let hidden = returned(insert, &functions, given(&[row(9, "z", 9.0, "y")]));
        let error = written(&postgres, hidden).await.map(drop).unwrap_err();
        assert!(error.message.contains("RETURNING would show a row"), "{error}");
        assert_eq!(postgres.stored().await.len(), 4);
    });
}

/// A client names a row by its `rowid` for the rest of its transaction.
#[test]
fn row_is_named_by_its_id() {
    run(async {
        let postgres = InPostgres::make(&held()).await;
        let read = json!({ "read": {
            "baseSchema": {
                "names": ["id", "rowid"],
                "struct": { "types": [plans::nullable_type("i64"), plans::nullable_type("i64")] }
            },
            "namedTable": { "names": ["main", "items"] }
        } });
        let mut transaction = postgres.served.begin(false).await.unwrap();
        let plan = n6k_fusion_testing::suite::plan(read, 2, &Functions::default());
        let found: Vec<RecordBatch> = transaction.read(plan).await.unwrap().batches.try_collect().await.unwrap();
        let ids = found[0].column(1).as_primitive::<arrow::datatypes::Int64Type>();
        let third = (0..4).find(|i| found[0].column(0).as_primitive::<arrow::datatypes::Int64Type>().value(*i) == 3);
        let mut functions = Functions::default();
        let named = functions.call("equal", "bool", &[field(0), literal("i64", ids.value(third.unwrap()))]);
        let mut delete = change::<Made>(json!({ "verb": 3, "condition": named }), &functions, None);
        delete.write.target_columns = vec!["rowid".to_owned()];
        assert!(matches!(transaction.write(delete).await.unwrap(), Written::Count(1)));
        transaction.commit().await.unwrap();
        assert_eq!(postgres.stored().await, [&held()[..2], &held()[3..]].concat());
    });
}
