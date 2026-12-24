//! Postgres beside others: what it runs of a plan, and what is run over its rows.

use std::sync::Arc;

use n6k_fusion_core::Core;
use n6k_fusion_protocol::provider::{GrantSpec, Provider as _};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{holding, row};
use n6k_fusion_testing::plans::{Functions, WIDTH, field, filter, literal, select, table};
use n6k_fusion_testing::run;
use n6k_fusion_testing::suite::{plan, read};
use serde_json::json;

use crate::upstream::InPostgres;

#[test]
fn join_of_postgres_and_memory() {
    run(async {
        let postgres = InPostgres::make(&[row(1, "a", 1.0, "x"), row(2, "b", 2.0, "y")]).await;
        let core = Core::new(vec![
            ("pg".to_owned(), postgres.provider()),
            ("mem".to_owned(), holding(&[row(2, "two", 20.0, "y"), row(3, "three", 30.0, "z")])),
        ]);
        let mut functions = Functions::default();
        let same = functions.call("equal", "bool", &[field(0), field(WIDTH)]);
        let joined = json!({ "join": {
            "left": table(&["pg", "main", "items"]), "right": table(&["mem", "main", "items"]),
            "expression": same, "type": "JOIN_TYPE_LEFT"
        } });
        let ids = select(joined, 2 * WIDTH, &[field(0), field(WIDTH + 1)]);
        let mut transaction = core.begin(true).await.unwrap();
        use futures::TryStreamExt;
        let rows: Vec<arrow::array::RecordBatch> =
            transaction.read(plan(ids, 2, &functions)).await.unwrap().batches.try_collect().await.unwrap();
        let mut said: Vec<String> = Vec::new();
        for batch in &rows {
            for i in 0..batch.num_rows() {
                let value = |at: usize| arrow::util::display::array_value_to_string(batch.column(at), i).unwrap();
                said.push(format!("{} {}", value(0), value(1)));
            }
        }
        said.sort();
        assert_eq!(said, ["1 ", "2 two"]);
    });
}

/// `abs` is computed here.
#[test]
fn what_postgres_lacks_runs_over_its_rows() {
    run(async {
        let postgres = InPostgres::make(&[row(1, "a", -1.5, "x"), row(2, "b", -2.5, "y")]).await;
        let core = Core::new(vec![("pg".to_owned(), postgres.provider())]);
        let mut functions = Functions::default();
        let absolute = functions.call("abs", "fp64", &[field(2)]);
        let is_y = functions.call("equal", "bool", &[field(3), literal("string", "y")]);
        let relation = select(filter(table(&["pg", "main", "items"]), is_y), WIDTH, &[field(0), absolute]);
        let found: Vec<(i64, f64)> = {
            use futures::TryStreamExt;
            let mut transaction = core.begin(true).await.unwrap();
            let batches: Vec<arrow::array::RecordBatch> =
                transaction.read(plan(relation, 2, &functions)).await.unwrap().batches.try_collect().await.unwrap();
            use arrow::array::AsArray;
            use arrow::datatypes::{Float64Type, Int64Type};
            batches
                .iter()
                .flat_map(|batch| {
                    let ids = batch.column(0).as_primitive::<Int64Type>().values().to_vec();
                    ids.into_iter().zip(batch.column(1).as_primitive::<Float64Type>().values().to_vec())
                })
                .collect()
        };
        assert_eq!(found, [(2, 2.5)]);
    });
}

/// It is sent as `Granted`, which Postgres applies.
#[test]
fn grant_of_a_catalog_is_applied_by_postgres() {
    run(async {
        let held = [row(1, "a", 1.0, "x"), row(2, "b", 2.0, "y"), row(3, "c", 3.0, "x")];
        let postgres = InPostgres::make(&held).await;
        let catalog = Arc::new(n6k_fusion_provider_narrowed::Narrowed::new(postgres.provider()));
        let grants = vec![GrantSpec::new("main", "items", "select", Some("cat = 'x' AND id > 1"))];
        assert_eq!(catalog.set_grants(grants).await.unwrap(), []);
        let all = plan(table(&["main", "items"]), WIDTH, &Functions::default());
        let ids: Vec<i64> = read(&*catalog, all).await.unwrap().iter().map(|row| row.0).collect();
        assert_eq!(ids, [3]);
    });
}
