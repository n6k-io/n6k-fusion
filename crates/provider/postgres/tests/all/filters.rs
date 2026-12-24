//! A grant's filter is its owner's own SQL, and nothing but a condition over its table.

use n6k_fusion_protocol::provider::{ErrorKind, GrantSpec, Provider as _};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Row, row};
use n6k_fusion_testing::plans::{Functions, WIDTH, table};
use n6k_fusion_testing::run;
use n6k_fusion_testing::suite::{Makes as _, plan, read};

use crate::upstream::{InPostgres, Made};

fn held() -> Vec<Row> {
    vec![row(1, "a", 1.0, "x"), row(2, "b", 2.0, "y"), row(3, ")", 3.0, "it's"), row(4, "$sub", 4.0, "y")]
}

fn select(filter: &str) -> Vec<GrantSpec> {
    vec![GrantSpec::new("main", "items", "select", Some(filter))]
}

#[test]
fn ends_where_its_own_condition_does() {
    run(async {
        let postgres = InPostgres::make(&held()).await;
        for filter in [
            "cat = 'x') OR (TRUE",
            "cat = 'x')",
            "(cat = 'x'",
            "cat = 'x' /*",
            "cat = 'x' /* /* */",
            "cat = 'x",
            "cat = \"x",
            "cat = $q$x",
            "TRUE; DROP TABLE main.items",
            "TRUE OFFSET 0",
            "cat = 'x' UNION SELECT 1",
            "",
            "-- nothing",
            "id",
            "1",
            "count(*) > 0",
            "nope = 1",
            "items.id = 1",
            "id = ?",
            "$sub IS NULL OR id = $1x",
        ] {
            let problems = postgres.served.set_grants(select(filter)).await.unwrap();
            assert_eq!(problems.len(), 1, "{filter:?}: {problems:?}");
            assert_eq!(problems[0].0, "main.items");
            let all = plan(table(Made::ITEMS), WIDTH, &Functions::default());
            let closed = read(&*postgres.served, all).await.unwrap_err();
            assert_eq!(closed.kind, ErrorKind::Invalid, "{filter:?}: {closed}");
            assert!(!closed.message.contains("SQLSTATE"), "{filter:?}: {closed}");
        }
        assert_eq!(postgres.stored().await, held());
    });
}

#[test]
fn is_read_as_postgres_reads_it() {
    run(async {
        let postgres = InPostgres::make(&held()).await;
        for (filter, shown) in [
            ("cat = 'x' -- ) OR TRUE", vec![1]),
            ("cat = 'x' /* ) */ OR name = ')'", vec![1, 3]),
            ("cat = $$x$$", vec![1]),
            ("cat = $q$it's$q$", vec![3]),
            ("cat = E'it\\'s'", vec![3]),
            ("name = '$sub'", vec![4]),
            ("\"cat\" = 'x'", vec![1]),
            ("\n  id > 1\n  AND id < 4\n", vec![2, 3]),
            ("id IN (SELECT 1 + g FROM generate_series(1, 2) g)", vec![2, 3]),
            ("EXISTS (SELECT FROM main.hidden h WHERE h.id = n6k_row.id)", vec![1]),
            ("cat = NULL", vec![]),
        ] {
            assert_eq!(postgres.served.set_grants(select(filter)).await.unwrap(), [], "{filter:?}");
            let all = plan(table(Made::ITEMS), WIDTH, &Functions::default());
            let found: Vec<i64> = read(&*postgres.served, all).await.unwrap().iter().map(|row| row.0).collect();
            assert_eq!(found, shown, "{filter:?}");
        }
    });
}

/// Each is of whichever type it is compared with, and never SQL.
#[test]
fn names_are_values() {
    run(async {
        let postgres = InPostgres::make(&held()).await;
        let filter = "id = $id AND name = $name AND (price > $least OR $all) AND $none::text IS NULL";
        assert_eq!(postgres.served.set_grants(select(filter)).await.unwrap(), []);
        let all = || plan(table(Made::ITEMS), WIDTH, &Functions::default());
        for (id, name, everything, shown) in [
            (rmpv::Value::from(2), "b", false, vec![2]),
            ("2".into(), "b", false, vec![2]),
            (2.into(), "b' OR TRUE --", true, vec![]),
            (1.into(), "a", false, vec![]),
            (1.into(), "a", true, vec![1]),
        ] {
            let values: [(&str, rmpv::Value); 5] = [
                ("id", id),
                ("name", name.into()),
                ("least", 1.5.into()),
                ("all", everything.into()),
                ("none", rmpv::Value::Nil),
            ];
            let context = values.into_iter().map(|(name, value)| (name.to_owned(), value)).collect();
            let bound = postgres.served.bind(&context).unwrap().unwrap();
            let found: Vec<i64> = read(&*bound, all()).await.unwrap().iter().map(|row| row.0).collect();
            assert_eq!(found, shown, "{context:?}");
        }
        let nested = [("id".to_owned(), rmpv::Value::Array(vec![]))].into();
        assert!(postgres.served.bind(&nested).is_err());
    });
}

/// It names the table's own columns, whatever a statement calls its parts.
#[test]
fn columns_may_have_any_name() {
    use futures::StreamExt;
    use n6k_fusion_protocol::provider::{Change, Rows, Source, Write, Written};
    use serde_json::json;
    run(async {
        let postgres = InPostgres::make(&held()).await;
        let names = ["c0", "n", "o", "t", "c", "taken", "q", "verb", "keeps", "n6k_row", "n6k_from", "x y\"z"];
        let quoted: Vec<String> = names.iter().map(|name| format!("\"{}\"", name.replace('"', "\"\""))).collect();
        let columns = quoted.iter().map(|name| format!("{name} bigint")).collect::<Vec<_>>().join(", ");
        let ones = vec!["1"; names.len()].join(", ");
        let make = format!("CREATE TABLE main.odd ({columns}); INSERT INTO main.odd VALUES ({ones})");
        postgres.admin.batch_execute(&make).await.unwrap();
        let odd = crate::upstream::open(crate::upstream::DATABASE, 5432, &["odd"]).await;
        let all_one = quoted.iter().map(|name| format!("{name} > 0")).collect::<Vec<_>>().join(" AND ");
        for clause in ["WHEN_MATCHED", "WHEN_NOT_MATCHED_BY_SOURCE"] {
            let grants = ["select", "update", "insert"].map(|verb| GrantSpec::new("main", "odd", verb, Some(&all_one)));
            assert_eq!(odd.set_grants(grants.into()).await.unwrap(), []);
            let source = arrow::array::Int64Array::from(vec![if clause == "WHEN_MATCHED" { 1 } else { 5 }]);
            let source = arrow::array::RecordBatch::try_from_iter([("a", std::sync::Arc::new(source) as _)]).unwrap();
            let mut functions = Functions::default();
            let same = functions.call(
                "equal",
                "bool",
                &[n6k_fusion_testing::plans::field(0), n6k_fusion_testing::plans::field(1)],
            );
            let write: Write = serde_json::from_value(json!({
                "schema": "main", "table": "odd", "merge": true, "targetColumns": ["taken"], "sourceWidth": 1,
                "condition": same, "returning": names,
                "actions": [{
                    "when": clause, "type": "MERGE_UPDATE", "columns": ["x y\"z"],
                    "values": [n6k_fusion_testing::plans::literal("i64", "7")]
                }]
            }))
            .unwrap();
            let change = Change {
                write,
                declared: plan(table(Made::ITEMS), WIDTH, &functions).extensions,
                source: Some(Source::Rows(Rows {
                    schema: source.schema(),
                    batches: futures::stream::iter([Ok(source)]).boxed(),
                })),
                continues: false,
                more: false,
            };
            let mut transaction = odd.begin(false).await.unwrap();
            let Written::Rows(rows) = transaction.write(change).await.unwrap() else { panic!("a count") };
            let rows: Vec<_> = rows.batches.map(Result::unwrap).collect().await;
            assert_eq!(rows[0].num_rows(), 1, "{clause}");
            transaction.rollback().await;
        }
    });
}
