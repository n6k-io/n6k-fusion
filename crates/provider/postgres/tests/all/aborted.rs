//! A transaction Postgres has aborted.

use datafusion::arrow::datatypes::DataType;
use datafusion::logical_expr::{LogicalPlanBuilder, cast, col};
use futures::StreamExt;
use n6k_fusion_core::write::{Output, Plan};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{insert_into_items, row, scan_of_items};
use n6k_fusion_testing::run;
use std::sync::Arc;

use crate::upstream::InPostgres;

#[test]
fn commit_after_a_failed_read_is_an_error() {
    run(async {
        let held = [row(1, "a", 1.0, "x")];
        let postgres = InPostgres::make(&held).await;
        let database = postgres.database();
        let transaction = database.begin(false).await.unwrap();
        database.execute(Arc::clone(&transaction), insert_into_items(&[row(2, "b", 2.0, "y")])).await.unwrap();

        let number = cast(col("name"), DataType::Int64);
        let failing = LogicalPlanBuilder::from(scan_of_items()).project([number]).unwrap().build().unwrap();
        let Output::Rows(mut rows) = database.execute(Arc::clone(&transaction), Plan::Read(failing)).await.unwrap()
        else {
            panic!("a count")
        };
        assert!(rows.next().await.unwrap().unwrap_err().to_string().contains("invalid input syntax"));
        drop(rows);

        let error = transaction.commit().await.unwrap_err().to_string();
        assert!(error.contains("aborted"), "{error}");
        drop(transaction);
        assert_eq!(postgres.stored().await, held);
    });
}
