//! A transaction Postgres has aborted.

use futures::TryStreamExt;
use n6k_fusion_protocol::provider::{Provider as _, Written};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::row;
use n6k_fusion_testing::plans::{Functions, WIDTH, cast, field, select, table};
use n6k_fusion_testing::run;
use n6k_fusion_testing::suite::{insert, plan};

use crate::upstream::{InPostgres, Made};

#[test]
fn commit_after_a_failed_read_is_an_error() {
    run(async {
        let held = [row(1, "a", 1.0, "x")];
        let postgres = InPostgres::make(&held).await;
        let mut transaction = postgres.served.begin(false).await.unwrap();
        let written = transaction.write(insert::<Made>(&[row(2, "b", 2.0, "y")])).await.unwrap();
        assert!(matches!(written, Written::Count(1)));

        let number = select(table(&["main", "items"]), WIDTH, &[cast(field(1), "i64")]);
        let rows = transaction.read(plan(number, 1, &Functions::default())).await.unwrap();
        let error = rows.batches.try_collect::<Vec<_>>().await.unwrap_err();
        assert!(error.message.contains("invalid input syntax"), "{error}");

        let error = transaction.commit().await.unwrap_err();
        assert!(error.message.contains("aborted"), "{error}");
        assert_eq!(postgres.stored().await, held);
    });
}
