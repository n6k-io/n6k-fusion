//! Intervals, which Postgres counts in microseconds.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, IntervalMonthDayNanoArray};
use datafusion::arrow::datatypes::IntervalMonthDayNano;
use datafusion::arrow::record_batch::RecordBatch;
use n6k_fusion_testing::client::{Client, ipc};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::plans::{self, captured, field, literal};
use n6k_fusion_testing::{run, serving};
use serde_json::json;

use crate::upstream::{DATABASE, InPostgres, open};

#[test]
fn are_read_and_written() {
    run(async {
        let postgres = InPostgres::make(&[]).await;
        let make = "CREATE TABLE main.spans (every interval); INSERT INTO main.spans VALUES ('1 mon 2 days 3 us')";
        postgres.admin.batch_execute(make).await.unwrap();
        let database = open(DATABASE, 5432, &["spans"]).await;
        let mut client = Client::new(&serving([("pg", database)]), &["pg"]).await;

        let interval = json!({ "userDefined": {
            "nullability": "NULLABILITY_NULLABLE", "typeReference": 0, "typeParameters": [{ "string": "INTERVAL" }]
        } });
        let read = json!({ "read": {
            "baseSchema": { "names": ["every"], "struct": { "types": [interval], "nullability": "NULLABILITY_REQUIRED" } },
            "namedTable": { "names": ["pg", "main", "spans"] }
        } });
        let constant = json!({ "cast": {
            "type": interval, "input": literal("string", "-1 month -00:00:01.5"),
            "failureBehavior": "FAILURE_BEHAVIOR_THROW_EXCEPTION"
        } });
        let rows = client.alone(1, &plans::query(plans::select(read, 1, &[field(0), constant]), 2)).await.unwrap();
        let held = |of| Arc::new(IntervalMonthDayNanoArray::from(vec![of])) as ArrayRef;
        assert_eq!(rows[0].column(0), &held(Some(IntervalMonthDayNano::new(1, 2, 3000))));
        assert_eq!(rows[0].column(1), &held(Some(IntervalMonthDayNano::new(-1, 0, -1_500_000_000))));

        let into = [("table", "spans".into()), ("targetColumns", json!(["every"])), ("setColumns", json!(["every"]))];
        let mut plan = captured("insert", &[&into[..], &[("sourceWidth", 1.into())]].concat());
        let write = plan.pointer_mut("/relations/0/root/input/extensionSingle/input/extensionSingle").unwrap();
        write["input"]["extensionLeaf"]["detail"]["types"] = json!([interval]);
        let mut insert = async |nanos| {
            let sent: ArrayRef =
                Arc::new(IntervalMonthDayNanoArray::from(vec![Some(IntervalMonthDayNano::new(0, 1, nanos)), None]));
            let link = client.link(1, None);
            client.insert_with(link, &plan, &ipc(&RecordBatch::try_from_iter([("every", sent)]).unwrap()));
            client.reply(link).await?;
            client.end(link, "COMMIT").await
        };
        insert(5000).await.unwrap();
        let error = insert(1).await.unwrap_err();
        assert!(error.contains("finer than a microsecond"), "{error}");
        let count = async |of: &str| postgres.count(&format!("SELECT count(*) FROM main.spans WHERE every {of}")).await;
        assert_eq!((count("= '1 day 5 us'").await, count("IS NULL").await, count("IS NOT NULL").await), (1, 1, 2));
    });
}
