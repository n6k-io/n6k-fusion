//! Columns of a remote, read as they are read there.

use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanArray, Decimal128Array, RecordBatch, StringArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema};
use async_trait::async_trait;
use futures::TryStreamExt;
use n6k_fusion_common::types::{self, Columns, Type};
use n6k_fusion_protocol::provider::{Error, Provider};
use n6k_fusion_scan::{Expr, ScannedRows, Source, SourceTable};
use n6k_fusion_testing::memory::{self, info};
use n6k_fusion_testing::plans::{self, Functions, field};
use n6k_fusion_testing::suite::plan;
use n6k_fusion_testing::{run, serving};
use serde_json::{Value as Json, json};

use crate::remote::open_to_all;

/// `main.held (v)`
struct Holds(RecordBatch);

#[async_trait]
impl Source for Holds {
    fn tables(&self) -> Vec<SourceTable> {
        vec![SourceTable { primary_keys: Vec::new(), row_ids: false, ..info("held", &self.0.schema(), &["select"]) }]
    }

    async fn scan(&self, _: &str, _: &str, _: &[String], _: &[Expr], _: Option<&Expr>) -> Result<ScannedRows, Error> {
        Ok(vec![Columns::of_table(&self.0.schema()).fit(&self.0).unwrap()].into())
    }
}

fn holds(values: ArrayRef, of: Field) -> Holds {
    Holds(RecordBatch::try_new(Arc::new(Schema::new(vec![of])), vec![values]).unwrap())
}

fn read(of: &Json) -> Json {
    json!({ "read": {
        "baseSchema": { "names": ["v"], "struct": { "types": [of], "nullability": "NULLABILITY_REQUIRED" } },
        "namedTable": { "names": ["main", "held"] }
    } })
}

async fn rows(provider: &dyn Provider, relation: Json, functions: &Functions) -> Result<Vec<RecordBatch>, Error> {
    let mut transaction = provider.begin(true).await?;
    transaction.read(plan(relation, 1, functions)).await?.batches.try_collect().await
}

#[test]
fn each_type_is_read_as_it_is_there() {
    run(async {
        for (name, text) in [
            ("BIGINT", "7"),
            ("UBIGINT", "18446744073709551615"),
            ("HUGEINT", "170141183460469231731687303715884105727"),
            ("DECIMAL(10,2)", "-12.50"),
            ("VARCHAR", "it's"),
            ("DATE", "1970-01-02"),
            ("TIME", "00:00:00.000001"),
            ("TIMESTAMP", "1970-01-01 00:00:00.000001"),
            ("TIMESTAMP_NS", "1970-01-01 00:00:00.000000001"),
            ("TIMESTAMPTZ", "1970-01-01T00:00:01Z"),
            ("UUID", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
            ("BLOB", "ab"),
        ] {
            let of: Type = name.parse().unwrap();
            let one: ArrayRef = Arc::new(StringArray::from(vec![Some(text), None]));
            let held = of.fit_from(&Type::Text, &one).unwrap_or_else(|_| cast(&one, &of.storage()).unwrap());
            let source = || holds(Arc::clone(&held), of.field("v", true));
            let there = memory::open_to_all(source());
            let here = open_to_all(serving([("remote", memory::open_to_all(source()))]), "remote").await;
            assert_eq!(here.tables()[0].columns, there.tables()[0].columns, "{name}");
            let relation = read(&serde_json::to_value(types::to_substrait(&of)).unwrap());
            let none = Functions::default();
            let found = [&*there, &*here].map(|provider| rows(provider, relation.clone(), &none));
            let [there, here] = futures::future::join_all(found).await.try_into().unwrap();
            assert_eq!(here.unwrap()[0].column(0), there.unwrap()[0].column(0), "{name}");
        }
    });
}

/// It may be tested for NULL, as there, and not read.
#[test]
fn column_of_a_type_that_is_not_supported_there_is_not_here() {
    run(async {
        let held = Decimal128Array::from(vec![Some(1), None]).with_precision_and_scale(10, -2).unwrap();
        let of = Field::new("v", DataType::Decimal128(10, -2), true);
        let remote = serving([("remote", memory::open_to_all(holds(Arc::new(held), of)))]);
        let here = open_to_all(remote, "remote").await;
        let text = plans::nullable_type("string");
        let mut functions = Functions::default();
        let is_null = functions.call("is_null", "bool", &[field(0)]);
        let found = rows(&*here, plans::select(read(&text), 1, &[is_null]), &functions).await.unwrap();
        assert_eq!(found[0].column(0).as_ref(), &BooleanArray::from(vec![false, true]) as &dyn arrow::array::Array);
        let error = rows(&*here, read(&text), &Functions::default()).await.unwrap_err();
        assert!(error.message.contains("is not a type n6k-fusion supports"), "{error}");
    });
}
