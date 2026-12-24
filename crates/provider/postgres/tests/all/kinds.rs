//! Each type Postgres has: read, compared with a constant, and written.

use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch};
use arrow::util::display::array_value_to_string;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_common::types::{Type, to_substrait};
use n6k_fusion_protocol::provider::{Change, Error, ErrorKind, GrantSpec, Provider as _, Rows, Source, Write, Written};
use n6k_fusion_protocol::substrait::proto::Plan;
use n6k_fusion_provider_postgres::PostgresProvider;
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::plans::{Functions, field, filter, literal, select};
use n6k_fusion_testing::run;
use n6k_fusion_testing::suite::plan;
use serde_json::{Value as Json, json};

use crate::upstream::{DATABASE, InPostgres, open, table};

/// `(its type there, its type here, its value there, the same as a client says it)`
const KINDS: &[(&str, &str, &str, &str)] = &[
    ("boolean", "BOOLEAN", "true", "true"),
    ("smallint", "SMALLINT", "-32768", "-32768"),
    ("integer", "INTEGER", "7", "7"),
    ("bigint", "BIGINT", "9223372036854775807", "9223372036854775807"),
    ("real", "FLOAT", "0.1", "0.1"),
    ("double precision", "DOUBLE", "0.1", "0.1"),
    ("double precision", "DOUBLE", "'-Infinity'", "-inf"),
    ("numeric(12,4)", "DECIMAL(12,4)", "-12.5", "-12.5000"),
    ("numeric", "DOUBLE", "2.5", "2.5"),
    ("text", "VARCHAR", "E'it''s \\\\ x'", "it's \\ x"),
    ("varchar(9)", "VARCHAR", "'a'", "a"),
    ("char(3)", "VARCHAR", "'a'", "a"),
    ("bytea", "BLOB", "'\\x00ff5c'", "\\x00\\xFF\\x5C"),
    ("bit(5)", "BIT", "B'10110'", "10110"),
    ("date", "DATE", "'2024-02-29'", "2024-02-29"),
    ("time", "TIME", "'12:34:56.000001'", "12:34:56.000001"),
    ("timetz", "TIME WITH TIME ZONE", "'01:02:03.5+05:30'", "01:02:03.5+05:30"),
    ("timestamp", "TIMESTAMP", "'2024-01-02 03:04:05.000006'", "2024-01-02 03:04:05.000006"),
    ("timestamptz", "TIMESTAMP WITH TIME ZONE", "'2024-01-02 03:04:05+02'", "2024-01-02 01:04:05Z"),
    ("interval", "INTERVAL", "'1 mon 2 days 00:00:03'", "1 month 2 days 00:00:03"),
    ("uuid", "UUID", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
    ("jsonb", "JSON", "'{\"a\": 1}'", "{\"a\": 1}"),
    ("main.level", "ENUM('low', 'high')", "'high'", "high"),
    ("main.word", "VARCHAR", "'a'", "a"),
];

/// A row of a value and one of NULL, under the filter that shows both.
async fn holding(postgres: &InPostgres, there: &str, value: &str) -> Arc<PostgresProvider> {
    let make = format!(
        "DROP TABLE IF EXISTS main.kinds; DROP TYPE IF EXISTS main.level, main.word CASCADE;
         CREATE TYPE main.level AS ENUM ('low', 'high'); CREATE DOMAIN main.word AS text;
         CREATE TABLE main.kinds (id bigint, v {there}); INSERT INTO main.kinds VALUES (1, {value}), (2, NULL)"
    );
    postgres.admin.batch_execute(&make).await.unwrap_or_else(|e| panic!("{there}: {e:?}"));
    open(DATABASE, 5432, &["kinds"]).await
}

fn of(name: &str) -> Json {
    serde_json::to_value(to_substrait(&name.parse::<Type>().unwrap())).unwrap()
}

fn reading(here: &Json) -> Json {
    json!({ "read": {
        "baseSchema": { "names": ["id", "v"], "struct": { "types": [of("BIGINT"), here] } },
        "namedTable": { "names": ["main", "kinds"] }
    } })
}

fn said(text: &str, here: &str) -> Json {
    json!({ "cast": {
        "type": of(here), "input": literal("string", text), "failureBehavior": "FAILURE_BEHAVIOR_THROW_EXCEPTION"
    } })
}

async fn read(provider: &PostgresProvider, plan: Plan) -> Result<Vec<RecordBatch>, Error> {
    provider.begin(true).await?.read(plan).await?.batches.try_collect().await
}

#[test]
fn read_compared_and_written() {
    run(async {
        let postgres = InPostgres::make(&[]).await;
        for (there, here, value, text) in KINDS {
            let provider = holding(&postgres, there, value).await;
            let own: Type = here.parse().unwrap();
            let served = table(&*provider, "main", "kinds").columns;
            assert_eq!(Type::try_from(served.field(1)), Ok(own.clone()), "{there}");

            let all = plan(reading(&of(here)), 2, &Functions::default());
            let rows = read(&provider, all).await.unwrap_or_else(|e| panic!("{there}: {e}"));
            assert_eq!(Type::try_from(rows[0].schema().field(1)), Ok(own.clone()), "{there}");
            let held: ArrayRef = own.read_constant(text).unwrap();
            assert_eq!(rows[0].column(1).slice(0, 1).as_ref(), held.as_ref(), "{there}");
            assert!(rows[0].column(1).is_null(1), "{there}");

            let mut functions = Functions::default();
            // Neither tells whether two of these are the same.
            if own.comparable().is_ok() && *there != "interval" {
                let same = functions.call("equal", "bool", &[field(1), said(text, here)]);
                let found = read(&provider, plan(filter(reading(&of(here)), same), 2, &functions)).await;
                let found = found.unwrap_or_else(|e| panic!("{there}: {e}"));
                assert_eq!(found.iter().map(RecordBatch::num_rows).sum::<usize>(), 1, "{there}");
            }
            let constant = select(reading(&of(here)), 2, &[said(text, here)]);
            let constant = read(&provider, plan(constant, 1, &functions)).await;
            let constant = constant.unwrap_or_else(|e| panic!("{there}: {e}"));
            assert_eq!(constant[0].column(0).slice(0, 1).as_ref(), held.as_ref(), "{there}");

            let write: Write = serde_json::from_value(json!({
                "schema": "main", "table": "kinds", "verb": 1, "setColumns": ["id", "v"], "sourceWidth": 2
            }))
            .unwrap();
            let source =
                Rows { schema: rows[0].schema(), batches: futures::stream::iter(rows.into_iter().map(Ok)).boxed() };
            let change = Change {
                write,
                declared: Vec::new(),
                source: Some(Source::Rows(source)),
                continues: false,
                more: false,
            };
            let mut transaction = provider.begin(false).await.unwrap();
            let written = transaction.write(change).await.unwrap_or_else(|e| panic!("{there}: {e}"));
            assert!(matches!(written, Written::Count(2)), "{there}");
            transaction.commit().await.unwrap();
            let alike = "SELECT count(DISTINCT v::text) * 10 + count(*) FROM main.kinds";
            assert_eq!(postgres.count(alike).await, 14, "{there}");
        }
    });
}

/// One served as text: Postgres casts it itself.
#[test]
fn type_that_is_not_supported_is_cast_where_it_lies() {
    run(async {
        let postgres = InPostgres::make(&[]).await;
        let provider = holding(&postgres, "inet", "'10.0.0.1'").await;
        let own = json!({ "userDefined": { "typeReference": 0, "typeParameters": [{ "string": "n6k_unsupported" }] } });
        let to = |name: &str| {
            json!({ "cast": {
            "type": of(name), "input": field(1), "failureBehavior": "FAILURE_BEHAVIOR_THROW_EXCEPTION"
        } })
        };
        let mut functions = Functions::default();
        let is_null = functions.call("is_null", "bool", &[field(1)]);
        let shown = select(reading(&own), 2, &[to("VARCHAR"), is_null]);
        let shown = read(&provider, plan(shown, 2, &functions)).await.unwrap();
        assert_eq!(array_value_to_string(shown[0].column(0), 0).unwrap(), "10.0.0.1/32");
        assert_eq!(array_value_to_string(shown[0].column(1), 1).unwrap(), "true");

        let error = read(&provider, plan(reading(&own), 2, &functions)).await.unwrap_err();
        assert!(error.message.contains("inet is not a type n6k-fusion supports yet"), "{error}");
        let same = functions.call("equal", "bool", &[field(1), literal("string", "x")]);
        read(&provider, plan(filter(reading(&own), same), 2, &functions)).await.unwrap_err();
        // As Postgres compares an inet with one.
        let same = functions.call("equal", "bool", &[field(1), literal("string", "10.0.0.1")]);
        let found = select(filter(reading(&own), same), 2, &[field(0)]);
        let found = read(&provider, plan(found, 1, &functions)).await.unwrap();
        assert_eq!(found.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);

        // Written as its text, which Postgres reads as its own.
        let given = RecordBatch::try_from_iter([
            ("c0", Arc::new(arrow::array::Int64Array::from(vec![3])) as ArrayRef),
            ("c1", Arc::new(arrow::array::StringArray::from(vec!["10.0.0.2"])) as ArrayRef),
        ])
        .unwrap();
        let write: Write = serde_json::from_value(json!({
            "schema": "main", "table": "kinds", "verb": 1, "setColumns": ["id", "v"], "sourceWidth": 2
        }))
        .unwrap();
        let source = Rows { schema: given.schema(), batches: futures::stream::iter([Ok(given)]).boxed() };
        let change =
            Change { write, declared: Vec::new(), source: Some(Source::Rows(source)), continues: false, more: false };
        let mut transaction = provider.begin(false).await.unwrap();
        assert!(matches!(transaction.write(change).await.unwrap(), Written::Count(1)));
        transaction.commit().await.unwrap();
        assert_eq!(postgres.count("SELECT count(*) FROM main.kinds WHERE v = '10.0.0.2'").await, 1);
    });
}

/// Digits a double lacks are an error, which tells of no row that is hidden.
#[test]
fn numeric_of_no_size_loses_no_digits() {
    run(async {
        let postgres = InPostgres::make(&[]).await;
        let provider = holding(&postgres, "numeric", "12345678901234567890.1").await;
        let all = || plan(reading(&of("DOUBLE")), 2, &Functions::default());
        let error = read(&provider, all()).await.unwrap_err();
        assert!(error.message.contains("more digits than the DOUBLE"), "{error}");
        assert_eq!(error.kind, ErrorKind::Upstream);

        // Postgres runs what it reckons cheapest first: this costs more than reading the numeric does.
        let second = format!("{}id::text{} = '2'", "lower(upper(".repeat(20), "))".repeat(20));
        let grants = ["select", "update", "delete"]
            .map(|verb| GrantSpec::new("main", "kinds", verb, (verb == "select").then_some(second.as_str())));
        assert_eq!(provider.set_grants(grants.into()).await.unwrap(), []);
        let mut functions = Functions::default();
        let none = functions.call("is_null", "bool", &[field(1)]);
        let some = functions.call("gt", "bool", &[field(1), literal("fp64", 0.0)]);
        for detail in
            [json!({ "verb": 3 }), json!({ "verb": 2, "setColumns": ["id"], "values": [literal("i64", "5")] })]
        {
            let mut detail = detail;
            detail["schema"] = "main".into();
            detail["table"] = "kinds".into();
            detail["targetColumns"] = json!(["id", "v"]);
            detail["condition"] = some.clone();
            let change = Change {
                write: serde_json::from_value(detail).unwrap(),
                declared: plan(reading(&of("DOUBLE")), 2, &functions).extensions,
                source: None,
                continues: false,
                more: false,
            };
            let written = provider.begin(false).await.unwrap().write(change).await.unwrap();
            assert!(matches!(written, Written::Count(0)));
        }
        for (condition, count) in [(none, 1), (some, 0)] {
            let found = read(&provider, plan(filter(reading(&of("DOUBLE")), condition), 2, &functions)).await.unwrap();
            assert_eq!(found.iter().map(RecordBatch::num_rows).sum::<usize>(), count);
        }
    });
}

#[test]
fn lists() {
    run(async {
        let postgres = InPostgres::make(&[]).await;
        for (there, here, value) in [
            ("bigint[]", "BIGINT[]", "'{1,NULL,3}'"),
            ("text[]", "VARCHAR[]", "'{}'"),
            ("numeric(5,2)[]", "DECIMAL(5,2)[]", "'{1.25}'"),
        ] {
            let provider = holding(&postgres, there, value).await;
            let rows = read(&provider, plan(reading(&of(here)), 2, &Functions::default())).await.unwrap();
            let write: Write = serde_json::from_value(json!({
                "schema": "main", "table": "kinds", "verb": 1, "setColumns": ["id", "v"], "sourceWidth": 2
            }))
            .unwrap();
            let source =
                Rows { schema: rows[0].schema(), batches: futures::stream::iter(rows.into_iter().map(Ok)).boxed() };
            let change = Change {
                write,
                declared: Vec::new(),
                source: Some(Source::Rows(source)),
                continues: false,
                more: false,
            };
            let mut transaction = provider.begin(false).await.unwrap();
            transaction.write(change).await.unwrap_or_else(|e| panic!("{there}: {e}"));
            transaction.commit().await.unwrap();
            assert_eq!(postgres.count("SELECT count(DISTINCT v) * 10 + count(*) FROM main.kinds").await, 14, "{there}");
        }
    });
}
