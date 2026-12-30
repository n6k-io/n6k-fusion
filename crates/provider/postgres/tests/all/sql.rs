//! SQL a client sends whole.

use std::sync::Arc;

use arrow::util::display::array_value_to_string;
use futures::TryStreamExt;
use n6k_fusion_common::wire::plan::Work;
use n6k_fusion_core::Core;
use n6k_fusion_host_sql::Planner;
use n6k_fusion_protocol::provider::{Provider as _, Written};
use n6k_fusion_serving::sql::{Sql, SqlDialect};
use n6k_fusion_serving::work::change;
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{everything, row};
use n6k_fusion_testing::run;

use crate::upstream::InPostgres;

async fn planned(core: &Core, sql: &str) -> Work {
    Planner.plan(sql, SqlDialect::DuckDb, core, &[], Some("pg")).await.map_err(|e| e.message).unwrap().work
}

#[test]
fn positional_joins_pair_rows_by_their_order() {
    run(async {
        let held = [row(1, "a", 3.0, "x"), row(2, "b", 2.0, "y"), row(3, "c", 1.0, "x")];
        let made = InPostgres::make(&held).await;
        assert_eq!(made.served.set_grants(everything()).await.unwrap(), []);
        let core = Core::new(vec![("pg".to_owned(), Provider::provider(&made))]);
        let sql = "SELECT * FROM (SELECT id FROM items ORDER BY price) a
                   POSITIONAL JOIN (SELECT name FROM items ORDER BY id LIMIT 2) b";
        let Work::Read(plan) = planned(&core, sql).await else { panic!("a read") };
        let mut transaction = core.begin(true).await.unwrap();
        let batches: Vec<_> = transaction.read(*plan).await.unwrap().batches.try_collect().await.unwrap();
        let text = |column, i| array_value_to_string(column, i).unwrap();
        let rows = batches
            .iter()
            .flat_map(|batch| (0..batch.num_rows()).map(move |i| [0, 1].map(|column| text(batch.column(column), i))));
        assert_eq!(rows.collect::<Vec<_>>(), [["3", "a"], ["2", "b"], ["1", ""]]);
        transaction.rollback().await;
    });
}

#[test]
fn a_row_of_defaults_has_those_of_the_table() {
    run(async {
        let made = InPostgres::make(&[]).await;
        let defaults = "ALTER TABLE main.items ALTER id SET DEFAULT 7, ALTER name SET DEFAULT 'new'";
        made.admin.batch_execute(defaults).await.unwrap();
        assert_eq!(made.served.set_grants(everything()).await.unwrap(), []);
        let core = Core::new(vec![("pg".to_owned(), Arc::clone(&made.served) as _)]);
        let Work::Write(written) = planned(&core, "INSERT INTO items DEFAULT VALUES").await else { panic!("a write") };
        let mut transaction = core.begin(false).await.unwrap();
        assert!(matches!(
            transaction.write(change(*written, None, false, false).map_err(|e| e.message).unwrap()).await.unwrap(),
            Written::Count(1)
        ));
        transaction.commit().await.unwrap();
        assert_eq!(made.stored().await, [(7, Some("new".to_owned()), None, None)]);
    });
}
