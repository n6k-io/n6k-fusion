//! Each type, as a client names it in a plan.

use std::sync::{Arc, Mutex};

use arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, DurationMillisecondArray, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, IntervalMonthDayNanoArray, ListArray, NullArray,
    StringArray, StructArray, Time64MicrosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, IntervalMonthDayNano, Schema, SchemaRef, UInt64Type};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use n6k_fusion_common::types::Columns;
use n6k_fusion_protocol::provider::Error;
use n6k_fusion_scan::{Expr, Inserter, ScannedRows, Source, SourceTable};
use n6k_fusion_testing::client::{Client, ipc};
use n6k_fusion_testing::memory::{info, open_to_all};
use n6k_fusion_testing::plans::{self, Functions, captured, field, filter, literal, nullable_type};
use n6k_fusion_testing::{run, serving};
use serde_json::{Value as Json, json};

fn named(name: &str) -> Json {
    json!({ "userDefined": {
        "nullability": "NULLABILITY_NULLABLE", "typeReference": 0, "typeParameters": [{ "string": name }]
    } })
}

fn list_of(item: Json) -> Json {
    json!({ "list": { "nullability": "NULLABILITY_NULLABLE", "type": item } })
}

struct Case {
    named: Json,
    /// A value, and a NULL.
    held: ArrayRef,
    /// The value, if a plan can say it.
    text: Option<&'static str>,
}

fn cases() -> Vec<Case> {
    let case = |named, held, text| Case { named, held, text: Some(text) };
    let decimal = Decimal128Array::from(vec![Some(-1250), None]).with_precision_and_scale(10, 2).unwrap();
    let decimal_type = json!({ "decimal": { "nullability": "NULLABILITY_NULLABLE", "precision": 10, "scale": 2 } });
    let zoned = TimestampMicrosecondArray::from(vec![Some(1_000_001), None]).with_timezone("UTC");
    let unsigned = ListArray::from_iter_primitive::<UInt64Type, _, _>(vec![Some(vec![Some(u64::MAX), None]), None]);
    let fields = vec![Field::new("a", DataType::UInt64, true), Field::new("b c", DataType::Utf8, true)];
    let values: Vec<ArrayRef> = vec![
        Arc::new(UInt64Array::from(vec![Some(u64::MAX), None])),
        Arc::new(StringArray::from(vec![None, Some("x")])),
    ];
    let structs = StructArray::new(fields.into(), values, Some(NullBuffer::from(vec![true, false])));
    let of_structs = ListArray::new(
        Arc::new(Field::new("item", structs.data_type().clone(), true)),
        OffsetBuffer::from_lengths([2, 0]),
        Arc::new(structs.clone()),
        Some(NullBuffer::from(vec![true, false])),
    );
    let structure = named("STRUCT(a UBIGINT, \"b c\" VARCHAR)");
    vec![
        case(nullable_type("bool"), Arc::new(BooleanArray::from(vec![Some(true), None])), "true"),
        case(nullable_type("i8"), Arc::new(Int8Array::from(vec![Some(i8::MIN), None])), "-128"),
        case(nullable_type("i16"), Arc::new(Int16Array::from(vec![Some(-2), None])), "-2"),
        case(nullable_type("i32"), Arc::new(Int32Array::from(vec![Some(-4), None])), "-4"),
        case(nullable_type("i64"), Arc::new(Int64Array::from(vec![Some(-8), None])), "-8"),
        case(named("UTINYINT"), Arc::new(UInt8Array::from(vec![Some(u8::MAX), None])), "255"),
        case(named("USMALLINT"), Arc::new(UInt16Array::from(vec![Some(u16::MAX), None])), "65535"),
        case(named("UINTEGER"), Arc::new(UInt32Array::from(vec![Some(u32::MAX), None])), "4294967295"),
        case(named("UBIGINT"), Arc::new(UInt64Array::from(vec![Some(u64::MAX), None])), "18446744073709551615"),
        case(nullable_type("fp32"), Arc::new(Float32Array::from(vec![Some(0.1), None])), "0.1"),
        case(nullable_type("fp64"), Arc::new(Float64Array::from(vec![Some(0.1), None])), "0.1"),
        case(decimal_type, Arc::new(decimal), "-12.50"),
        case(nullable_type("string"), Arc::new(StringArray::from(vec![Some("it's"), None])), "it's"),
        case(nullable_type("binary"), Arc::new(BinaryArray::from(vec![Some(&b"\x00a"[..]), None])), "\\x00a"),
        case(nullable_type("date"), Arc::new(Date32Array::from(vec![Some(1), None])), "1970-01-02"),
        case(nullable_type("time"), Arc::new(Time64MicrosecondArray::from(vec![Some(1), None])), "00:00:00.000001"),
        case(named("TIMESTAMP_S"), Arc::new(TimestampSecondArray::from(vec![Some(1), None])), "1970-01-01 00:00:01"),
        case(
            named("TIMESTAMP_MS"),
            Arc::new(TimestampMillisecondArray::from(vec![Some(1), None])),
            "1970-01-01 00:00:00.001",
        ),
        case(
            nullable_type("timestamp"),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(1), None])),
            "1970-01-01 00:00:00.000001",
        ),
        case(
            named("TIMESTAMP_NS"),
            Arc::new(TimestampNanosecondArray::from(vec![Some(1), None])),
            "1970-01-01 00:00:00.000000001",
        ),
        case(nullable_type("timestampTz"), Arc::new(zoned), "1970-01-01 00:00:01.000001+00"),
        case(
            named("INTERVAL"),
            Arc::new(DurationMillisecondArray::from(vec![Some(86_401_000), None])),
            "1 day 00:00:01",
        ),
        Case { named: named("INTERVAL"), held: intervals(), text: None },
        Case { named: named("\"NULL\""), held: Arc::new(NullArray::new(2)), text: None },
        Case { named: list_of(named("UBIGINT")), held: Arc::new(unsigned), text: None },
        Case { named: structure.clone(), held: Arc::new(structs), text: None },
        Case { named: list_of(structure), held: Arc::new(of_structs), text: None },
    ]
}

fn intervals() -> ArrayRef {
    Arc::new(IntervalMonthDayNanoArray::from(vec![Some(IntervalMonthDayNano::new(1, 2, 3000)), None]))
}

/// `main.held (v)`
struct Holds {
    held: RecordBatch,
    inserted: Arc<Mutex<Vec<RecordBatch>>>,
}

impl Holds {
    fn new(values: &ArrayRef) -> Self {
        let schema = Schema::new(vec![Field::new("v", values.data_type().clone(), true)]);
        let held = RecordBatch::try_new(Arc::new(schema), vec![Arc::clone(values)]).unwrap();
        Self { held, inserted: Arc::default() }
    }
}

struct Keeps(Arc<Mutex<Vec<RecordBatch>>>);

impl Inserter for Keeps {
    fn insert(&self, _: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        self.0.lock().unwrap().extend(batches);
        Ok(())
    }
}

#[async_trait]
impl Source for Holds {
    fn tables(&self) -> Vec<SourceTable> {
        vec![SourceTable {
            primary_keys: Vec::new(),
            row_ids: false,
            ..info("held", &self.held.schema(), &["select", "insert"])
        }]
    }

    async fn scan(
        &self,
        _: &str,
        _: &str,
        columns: &[String],
        _: &[Expr],
        _: Option<&Expr>,
    ) -> Result<ScannedRows, Error> {
        let wanted: Vec<usize> = columns.iter().map(|c| self.held.schema().index_of(c).unwrap()).collect();
        let served = Columns::of_table(&self.held.schema()).fit(&self.held).unwrap();
        Ok(vec![served.project(&wanted).unwrap()].into())
    }

    fn inserter(&self, _: &str, _: &str) -> Option<Arc<dyn Inserter>> {
        Some(Arc::new(Keeps(Arc::clone(&self.inserted))))
    }
}

fn read(named: &Json) -> Json {
    json!({ "read": {
        "baseSchema": { "names": ["v"], "struct": { "types": [named], "nullability": "NULLABILITY_REQUIRED" } },
        "namedTable": { "names": ["db", "main", "held"] }
    } })
}

fn cast(input: Json, to: &Json) -> Json {
    json!({ "cast": { "type": to, "input": input, "failureBehavior": "FAILURE_BEHAVIOR_THROW_EXCEPTION" } })
}

async fn client_of(values: &ArrayRef) -> Client {
    Client::new(&serving([("db", open_to_all(Holds::new(values)))]), &["db"]).await
}

fn insert(named: &Json) -> Json {
    let into = [("table", "held".into()), ("targetColumns", json!(["v"])), ("setColumns", json!(["v"]))];
    let mut plan = captured("insert", &[&into[..], &[("sourceWidth", 1.into())]].concat());
    let write = plan.pointer_mut("/relations/0/root/input/extensionSingle/input/extensionSingle").unwrap();
    write["input"]["extensionLeaf"]["detail"]["types"] = json!([named]);
    plan
}

/// And what is inserted there.
async fn writer_of(values: &ArrayRef) -> (Client, Arc<Mutex<Vec<RecordBatch>>>) {
    let database = Holds::new(values);
    let inserted = Arc::clone(&database.inserted);
    (Client::new(&serving([("db", open_to_all(database))]), &["db"]).await, inserted)
}

#[track_caller]
fn assert_holds(batches: &[RecordBatch], expected: &ArrayRef, case: &Json) {
    let all = concat_batches(&batches.first().unwrap_or_else(|| panic!("no rows: {case}")).schema(), batches).unwrap();
    assert_eq!(all.column(0), expected, "{case}");
}

#[test]
fn each_is_read() {
    run(async {
        for Case { named, held, .. } in cases() {
            let mut client = client_of(&held).await;
            let rows = client.alone(1, &plans::query(read(&named), 1)).await;
            assert_holds(&rows.unwrap_or_else(|e| panic!("{named}: {e}")), &held, &named);
        }
    });
}

#[test]
fn each_is_compared_with_a_constant() {
    run(async {
        for Case { named, held, text } in cases() {
            let Some(text) = text else { continue };
            let mut client = client_of(&held).await;
            let mut functions = Functions::default();
            let constant = cast(literal("string", text), &named);
            let equal = functions.call("equal", "bool", &[field(0), constant]);
            let plan = functions.declared_in(plans::query(filter(read(&named), equal), 1));
            let rows = client.alone(1, &plan).await.unwrap_or_else(|e| panic!("{named}: {e}"));
            assert_holds(&rows, &held.slice(0, 1), &named);
        }
    });
}

#[test]
fn interval_constant_is_read() {
    run(async {
        let held = intervals();
        let mut client = client_of(&held).await;
        let constant = cast(literal("string", "1 month 2 days 00:00:00.000003"), &named("INTERVAL"));
        let select = plans::select(read(&named("INTERVAL")), 1, &[constant]);
        let rows = client.alone(1, &plans::query(select, 1)).await.unwrap();
        assert_eq!(rows[0].column(0).slice(0, 1).as_ref(), held.slice(0, 1).as_ref());
    });
}

#[test]
fn intervals_are_not_compared() {
    run(async {
        let mut client = client_of(&intervals()).await;
        let mut functions = Functions::default();
        let constant = cast(literal("string", "1 day"), &named("INTERVAL"));
        let equal = functions.call("equal", "bool", &[field(0), constant]);
        let filtered = filter(read(&named("INTERVAL")), equal);
        let sorted = json!({ "sort": { "input": read(&named("INTERVAL")), "sorts": [
            { "expr": field(0), "direction": "SORT_DIRECTION_ASC_NULLS_LAST" }
        ] } });
        for relation in [filtered, sorted] {
            let error = client.alone(1, &functions.declared_in(plans::query(relation, 1))).await.unwrap_err();
            assert!(error.contains("INTERVAL values cannot be compared"), "{error}");
        }
    });
}

#[test]
fn unsupported_type_of_a_source_that_runs_nothing_is_only_tested_for_null() {
    run(async {
        let held = arrow::compute::cast(&StringArray::from(vec![Some("100"), None]), &DataType::Decimal128(10, -2));
        let mut client = client_of(&held.unwrap()).await;
        let text = nullable_type("string");
        let bare = client.alone(1, &plans::query(read(&text), 1)).await.unwrap_err();
        let cast_here = plans::select(read(&text), 1, &[cast(field(0), &text)]);
        let cast_here = client.alone(1, &plans::query(cast_here, 1)).await.unwrap_err();
        for error in [bare, cast_here] {
            assert!(error.contains("column \"v\": Decimal128(10, -2) is not a type n6k-fusion supports"), "{error}");
        }
        let mut functions = Functions::default();
        let is_null = functions.call("is_null", "bool", &[field(0)]);
        let select = functions.declared_in(plans::query(plans::select(read(&text), 1, &[is_null]), 1));
        let rows = client.alone(1, &select).await.unwrap();
        let expected: ArrayRef = Arc::new(BooleanArray::from(vec![false, true]));
        assert_holds(&rows, &expected, &text);

        let count = functions.declare("count");
        let counted = plans::aggregate(read(&text), count, "i64", field(0));
        let counted = client.alone(1, &functions.declared_in(plans::query(counted, 1))).await;
        let counted = counted.unwrap_or_else(|e| panic!("{e}"));
        let expected: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        assert_holds(&counted, &expected, &nullable_type("i64"));
    });
}

/// As DuckDB sends one.
#[test]
fn list_literals() {
    run(async {
        let mut client = client_of(&(Arc::new(Int64Array::from(vec![1])) as _)).await;
        let of = list_of(nullable_type("string"));
        let select =
            plans::select(read(&nullable_type("i64")), 1, &[cast(literal("string", "[a, 'b, c', NULL]"), &of)]);
        let rows = client.alone(1, &plans::query(select, 1)).await.unwrap();
        let mut expected = arrow::array::ListBuilder::new(arrow::array::StringBuilder::new());
        expected.append_value([Some("a"), Some("b, c"), None]);
        assert_holds(&rows, &(Arc::new(expected.finish()) as ArrayRef), &of);
    });
}

#[test]
fn struct_literals_are_refused() {
    run(async {
        let mut client = client_of(&(Arc::new(Int64Array::from(vec![1])) as _)).await;
        let constant = cast(literal("string", "{'a': 1}"), &named("STRUCT(a INTEGER)"));
        let select = plans::select(read(&nullable_type("i64")), 1, &[constant]);
        let error = client.alone(1, &plans::query(select, 1)).await.unwrap_err();
        assert!(error.contains("does not serve STRUCT(\"a\" INTEGER) constants yet"), "{error}");
    });
}

/// By a name, and by what Substrait and DataFusion know but fusion does not.
#[test]
fn others_are_refused_by_name() {
    let structure = json!({ "struct": { "types": [nullable_type("i64")], "nullability": "NULLABILITY_NULLABLE" } });
    let others = [
        (named("VARIANT"), "VARIANT"),
        (named("STRUCT(a VARIANT)"), "STRUCT(a VARIANT)"),
        (list_of(named("VARIANT")), "VARIANT"),
        (structure, "STRUCT"),
    ];
    run(async {
        let held: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        for (other, name) in others {
            let mut client = client_of(&held).await;
            let select = plans::select(read(&nullable_type("i64")), 1, &[cast(field(0), &other)]);
            let read = client.alone(1, &plans::query(select, 1)).await.unwrap_err();
            assert!(read.contains(name) && read.contains("is not a type n6k-fusion supports"), "{name}: {read}");
        }
    });
}

#[test]
fn json_compared_by_its_value_is_refused() {
    run(async {
        let held: ArrayRef = Arc::new(StringArray::from(vec![Some("1"), None]));
        let mut client = client_of(&held).await;
        let refused = [
            ("equal", "compat_json_compare", "value", "does not do compat_json_compare value"),
            ("like", "compat_json_compare", "text", "like takes no option \"compat_json_compare\""),
            ("equal", "compat_other", "text", "equal takes no option \"compat_other\""),
        ];
        for (function, option, preference, refusal) in
            [[("equal", "compat_json_compare", "text", "")].as_slice(), &refused].concat()
        {
            let mut functions = Functions::default();
            let mut call = functions.call(function, "bool", &[field(0), literal("string", "1")]);
            call["scalarFunction"]["options"] = json!([{ "name": option, "preference": [preference] }]);
            let plan = functions.declared_in(plans::query(filter(read(&nullable_type("string")), call), 1));
            match client.alone(1, &plan).await {
                Ok(rows) => assert!(refusal.is_empty(), "{function} {option} {preference}: {rows:?}"),
                Err(error) => assert!(!refusal.is_empty() && error.contains(refusal), "{function} {option}: {error}"),
            }
        }
    });
}

#[test]
fn each_is_inserted() {
    run(async {
        for Case { named, held, .. } in cases() {
            let (mut client, inserted) = writer_of(&held).await;
            let link = client.link(1, None);
            client.insert_with(link, &insert(&named), &ipc(&Holds::new(&held).held));
            client.reply(link).await.unwrap_or_else(|e| panic!("{named}: {e}"));
            client.end(link, "COMMIT").await.unwrap();
            assert_holds(&inserted.lock().unwrap(), &held, &named);
        }
    });
}

#[test]
fn inserted_value_that_does_not_fit_is_refused() {
    run(async {
        let (mut client, _) = writer_of(&(Arc::new(Int32Array::from(vec![1])) as _)).await;
        let sent: ArrayRef = Arc::new(Int64Array::from(vec![1 << 40]));
        let link = client.link(1, None);
        client.insert_with(link, &insert(&nullable_type("i32")), &ipc(&Holds::new(&sent).held));
        let error = client.reply(link).await.unwrap_err();
        assert!(error.contains("does not fit exactly in a INTEGER"), "{error}");
    });
}

#[test]
fn only_null_is_inserted_into_a_column_of_an_unsupported_type() {
    run(async {
        let held = arrow::compute::cast(&StringArray::from(vec![Some("100"), None]), &DataType::Decimal128(10, -2));
        let (mut client, inserted) = writer_of(&held.unwrap()).await;
        let text = nullable_type("string");
        let mut insert = async |values: Vec<Option<&str>>| {
            let sent: ArrayRef = Arc::new(StringArray::from(values));
            let link = client.link(1, None);
            client.insert_with(link, &insert(&text), &ipc(&Holds::new(&sent).held));
            client.reply(link).await?;
            client.end(link, "COMMIT").await
        };
        let error = insert(vec![Some("200")]).await.unwrap_err();
        assert!(error.contains("column \"v\": Decimal128(10, -2) is not a type"), "{error}");
        insert(vec![None]).await.unwrap();
        assert_eq!(inserted.lock().unwrap().len(), 1);
    });
}
