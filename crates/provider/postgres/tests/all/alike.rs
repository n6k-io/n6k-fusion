//! Each relation and expression gives the rows here that DataFusion gives over the same table.

use arrow::array::RecordBatch;
use arrow::datatypes::DataType;
use arrow::util::display::array_value_to_string;
use n6k_fusion_protocol::provider::{GrantSpec, Provider as _};
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Memory, Row, granted, row};
use n6k_fusion_testing::plans::{
    self, Functions, WIDTH, aggregate, cast, field, filter, literal, nullable_type, query, select,
};
use n6k_fusion_testing::{run, serving};
use serde_json::{Value as Json, json};

use crate::upstream::InPostgres;

/// With each kind of row a join treats apart: alike, of no other's, and NULL. The last two a grant hides, and one of them
/// is no number.
fn held() -> Vec<Row> {
    vec![
        row(1, "1", 1.0, "x"),
        row(2, "2", 2.0, "x"),
        row(3, "3", 2.0, "y"),
        (4, None, None, None),
        (5, Some("5".to_owned()), Some(5.0), None),
        row(6, "hidden", 6.0, "x"),
        (7, None, Some(7.0), None),
    ]
}

const VISIBLE: &str = "id < 6";

fn table() -> Json {
    plans::table(&["d", "main", "items"])
}

fn below(input: Json, functions: &mut Functions, id: i64) -> Json {
    filter(input, functions.call("lt", "bool", &[field(0), literal("i64", id)]))
}

/// Sorted unless its order counts, each value as its text, after its column's type. DataFusion counts in types of its own.
fn said(batches: &[RecordBatch], ordered: bool) -> Vec<String> {
    let mut said = Vec::new();
    for batch in batches {
        for i in 0..batch.num_rows() {
            let value = |(column, field): (&arrow::array::ArrayRef, &arrow::datatypes::FieldRef)| {
                let of = match field.data_type() {
                    DataType::UInt64 | DataType::Int32 => &DataType::Int64,
                    of => of,
                };
                format!("{of} {:?}", (!column.is_null(i)).then(|| array_value_to_string(column, i)))
            };
            let schema = batch.schema();
            said.push(batch.columns().iter().zip(schema.fields()).map(value).collect::<Vec<_>>().join(" | "));
        }
    }
    if !ordered {
        said.sort();
    }
    said
}

struct Both {
    _postgres: InPostgres,
    here: Client,
    there: Client,
}

impl Both {
    async fn over(filter: Option<&str>) -> Self {
        let grants = || vec![GrantSpec::new("main", "items", "select", filter)];
        let postgres = InPostgres::make(&held()).await;
        assert_eq!(postgres.served.set_grants(grants()).await.unwrap(), []);
        let here = Client::new(&serving([("d", postgres.provider())]), &["d"]).await;
        let there = granted(Memory::new(&held()), grants());
        Self { _postgres: postgres, here, there: Client::new(&serving([("d", there)]), &["d"]).await }
    }

    /// What `relation` gives, and here as there.
    async fn read(&mut self, of: &str, relation: Json, width: usize, functions: &Functions, ordered: bool) -> usize {
        let plan = functions.declared_in(query(relation, width));
        let there = self.there.alone(1, &plan).await.unwrap_or_else(|e| panic!("{of}, by DataFusion: {e}"));
        let here = self.here.alone(1, &plan).await.unwrap_or_else(|e| panic!("{of}: {e}"));
        let there = said(&there, ordered);
        assert_eq!(said(&here, ordered), there, "{of}");
        there.len()
    }
}

/// Each `(name, relation, its width)`, over a table whose last rows are hidden or not.
async fn alike(cases: impl Fn(&mut Functions) -> Vec<(String, Json, usize)>) {
    let mut found = 0;
    for visible in [Some(VISIBLE), None] {
        let mut both = Both::over(visible).await;
        let mut functions = Functions::default();
        for (of, relation, width) in cases(&mut functions) {
            found += both.read(&format!("{of}, {visible:?}"), relation, width, &functions, false).await;
        }
    }
    assert!(found > 0);
}

fn join(kind: &str, left: Json, right: Json, on: Option<&Json>) -> Json {
    let mut join = json!({ "left": left, "right": right, "type": format!("JOIN_TYPE_{kind}") });
    if let Some(on) = on {
        join["expression"] = on.clone();
    }
    json!({ "join": join })
}

#[test]
fn joins() {
    run(alike(|functions| {
        let equal = functions.call("equal", "bool", &[field(2), field(WIDTH + 2)]);
        let turned = functions.call("equal", "bool", &[field(WIDTH + 3), field(3)]);
        let alike = functions.call("is_not_distinct_from", "bool", &[field(3), field(WIDTH + 3)]);
        let less = functions.call("lt", "bool", &[field(0), field(WIDTH)]);
        let both = functions.call("and", "bool", &[equal.clone(), alike.clone()]);
        let ranged = functions.call("and", "bool", &[turned.clone(), less.clone()]);
        let mut cases = Vec::new();
        for (kind, width) in [
            ("INNER", 2 * WIDTH),
            ("LEFT", 2 * WIDTH),
            ("RIGHT", 2 * WIDTH),
            ("OUTER", 2 * WIDTH),
            ("LEFT_SEMI", WIDTH),
            ("LEFT_ANTI", WIDTH),
            ("RIGHT_SEMI", WIDTH),
            ("RIGHT_ANTI", WIDTH),
        ] {
            for (how, on) in [
                ("=", &equal),
                ("= turned", &turned),
                ("not distinct", &alike),
                ("<", &less),
                ("= and not distinct", &both),
                ("= and <", &ranged),
            ] {
                // A full join is worked out by an equality.
                if kind == "OUTER" && ["not distinct", "<"].contains(&how) {
                    continue;
                }
                let right = below(table(), functions, 4);
                cases.push((format!("{kind} on {how}"), join(kind, table(), right, Some(on)), width));
            }
        }
        cases.push(("a cross join".to_owned(), json!({ "cross": { "left": table(), "right": table() } }), 2 * WIDTH));
        cases
    }));
}

/// `IN` is a mark join on `=`, NULL where only a NULL keeps it from being told; `EXISTS` one on `IS NOT DISTINCT FROM`.
#[test]
fn marks() {
    run(alike(|functions| {
        let equal = functions.call("equal", "bool", &[field(2), field(WIDTH + 2)]);
        let alike = functions.call("is_not_distinct_from", "bool", &[field(3), field(WIDTH + 3)]);
        let both = functions.call("and", "bool", &[alike.clone(), equal.clone()]);
        let with_null = |functions: &mut Functions| below(table(), functions, 5);
        let without_null = |functions: &mut Functions| below(table(), functions, 3);
        let nothing = |functions: &mut Functions| below(table(), functions, 0);
        let mut cases = Vec::new();
        for (how, on) in [("IN", &equal), ("EXISTS", &alike), ("IN of those alike", &both)] {
            for (of, right) in [
                ("some", without_null(functions)),
                ("some and a NULL", with_null(functions)),
                ("nothing", nothing(functions)),
            ] {
                cases.push((format!("{how} {of}"), join("LEFT_MARK", table(), right, Some(on)), WIDTH + 1));
            }
        }
        cases
    }));
}

#[test]
fn single_join_meets_one_row() {
    run(async {
        let mut both = Both::over(Some(VISIBLE)).await;
        let mut functions = Functions::default();
        let on = functions.call("equal", "bool", &[field(0), field(WIDTH)]);
        let one = join("LEFT_SINGLE", table(), below(table(), &mut functions, 3), Some(&on));
        both.read("one row each", one, 2 * WIDTH, &functions, false).await;
        // Two rows of price 2.
        let on = functions.call("equal", "bool", &[field(2), field(WIDTH + 2)]);
        let many = join("LEFT_SINGLE", table(), table(), Some(&on));
        let plan = functions.declared_in(query(many.clone(), 2 * WIDTH));
        let error = both.here.alone(1, &plan).await.unwrap_err();
        assert!(error.contains("More than one row returned by a subquery"), "{error}");
        let mut any = many;
        any["join"]["advancedExtension"] = json!({ "enhancement": {
            "@type": "type.googleapis.com/crossing.Compat",
            "options": [{ "name": "compat_single_rows", "preference": ["any"] }]
        } });
        let plan = functions.declared_in(query(any, 2 * WIDTH));
        let rows = both.here.alone(1, &plan).await.unwrap();
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
    });
}

#[test]
fn sets() {
    run(alike(|functions| {
        let parts = |input: Json| select(input, WIDTH, &[field(2), field(3)]);
        let (few, more) = (below(table(), functions, 3), table());
        let ops = ["UNION_ALL", "UNION_DISTINCT", "MINUS_PRIMARY", "INTERSECTION_MULTISET", "INTERSECTION_PRIMARY"];
        ops.map(|op| {
            let inputs = [parts(more.clone()), parts(few.clone())];
            (op.to_owned(), json!({ "set": { "inputs": inputs, "op": format!("SET_OP_{op}") } }), 2)
        })
        .into()
    }));
}

/// Of two types, the one that holds both.
#[test]
fn columns_of_a_union_are_of_one_type() {
    run(alike(|_| {
        let small = select(table(), WIDTH, &[literal("i16", 3)]);
        let set =
            json!({ "set": { "inputs": [select(table(), WIDTH, &[field(0)]), small], "op": "SET_OP_UNION_ALL" } });
        vec![("a union".to_owned(), set, 1)]
    }));
}

fn sort(input: Json, keys: &[(usize, &str)]) -> Json {
    let sorts: Vec<Json> = keys
        .iter()
        .map(|(at, how)| json!({ "expr": field(*at), "direction": format!("SORT_DIRECTION_{how}") }))
        .collect();
    json!({ "sort": { "input": input, "sorts": sorts } })
}

#[test]
fn rows_come_in_order() {
    run(async {
        let mut both = Both::over(None).await;
        let functions = Functions::default();
        for how in ["ASC_NULLS_FIRST", "ASC_NULLS_LAST", "DESC_NULLS_FIRST", "DESC_NULLS_LAST"] {
            let sorted = sort(table(), &[(3, how), (0, "DESC_NULLS_LAST")]);
            both.read(how, sorted.clone(), WIDTH, &functions, true).await;
            let some = json!({ "fetch": { "input": sorted, "offset": 1, "count": 3 } });
            assert_eq!(both.read(&format!("some {how}"), some, WIDTH, &functions, true).await, 3);
        }
        let rest = json!({ "fetch": { "input": sort(table(), &[(0, "ASC_NULLS_LAST")]), "offset": 5, "count": -1 } });
        assert_eq!(both.read("the rest", rest, WIDTH, &functions, true).await, 2);
    });
}

fn over(name: usize, arguments: &[Json], returns: &str, bounds: Json) -> Json {
    let mut window = json!({
        "functionReference": name, "outputType": nullable_type(returns), "invocation": "AGGREGATION_INVOCATION_ALL",
        "arguments": arguments.iter().map(|value| json!({ "value": value })).collect::<Vec<_>>(),
        "partitions": [field(3)],
        "sorts": [{ "expr": field(0), "direction": "SORT_DIRECTION_ASC_NULLS_LAST" }],
    });
    window.as_object_mut().unwrap().append(&mut bounds.as_object().unwrap().clone());
    json!({ "windowFunction": window })
}

#[test]
fn windows() {
    let running = json!({ "boundsType": "BOUNDS_TYPE_RANGE", "lowerBound": { "unbounded": {} }, "upperBound": { "currentRow": {} } });
    let near = json!({
        "boundsType": "BOUNDS_TYPE_ROWS", "lowerBound": { "preceding": { "offset": 1 } },
        "upperBound": { "following": { "offset": 1 } }
    });
    run(alike(|functions| {
        let mut calls = Vec::new();
        for (name, arguments, returns, bounds) in [
            ("rank", vec![], "i64", &running),
            ("dense_rank", vec![], "i64", &running),
            ("percent_rank", vec![], "fp64", &running),
            ("cume_dist", vec![], "fp64", &running),
            ("ntile", vec![literal("i64", 2)], "i64", &running),
            ("lead", vec![field(1)], "string", &running),
            ("lag", vec![field(2), literal("i64", 1)], "fp64", &running),
            ("first_value", vec![field(1)], "string", &near),
            ("last_value", vec![field(1)], "string", &near),
            ("nth_value", vec![field(2), literal("i64", 2)], "fp64", &near),
            ("sum", vec![field(2)], "fp64", &near),
            ("count", vec![], "i64", &near),
            ("avg", vec![field(2)], "fp64", &running),
        ] {
            let name_of = functions.declare(name);
            let call = over(name_of, &arguments, returns, bounds.clone());
            calls.push((name.to_owned(), select(table(), WIDTH, &[field(0), call]), 2));
        }
        calls
    }));
}

fn grouped(functions: &mut Functions, measures: &[(&str, usize)]) -> Json {
    let measures: Vec<Json> = measures
        .iter()
        .map(|(name, at)| {
            aggregate(json!({}), functions.declare(name), "fp64", field(*at))["aggregate"]["measures"][0].clone()
        })
        .collect();
    json!({ "aggregate": {
        "input": table(), "groupings": [{ "groupingExpressions": [field(3)] }], "measures": measures
    } })
}

#[test]
fn aggregates() {
    run(alike(|functions| {
        let all = grouped(functions, &[("count", 1), ("sum", 2), ("avg", 2), ("min", 1), ("max", 0), ("sum", 0)]);
        let mut some = grouped(functions, &[("count", 2), ("sum", 2)]);
        some["aggregate"]["measures"][0]["measure"]["invocation"] = "AGGREGATION_INVOCATION_DISTINCT".into();
        some["aggregate"]["measures"][1]["filter"] = functions.call("gt", "bool", &[field(0), literal("i64", 1)]);
        let distinct =
            json!({ "aggregate": { "input": table(), "groupings": [{ "groupingExpressions": [field(3)] }] } });
        let none = below(table(), functions, 0);
        let none = aggregate(none, functions.declare("sum"), "fp64", field(2));
        vec![
            ("of each kind".to_owned(), all, 7),
            ("of distinct and of some".to_owned(), some, 3),
            ("of nothing but keys".to_owned(), distinct, 1),
            ("of no rows".to_owned(), none, 1),
        ]
    }));
}

fn outer(at: usize) -> Json {
    json!({ "selection": { "directReference": { "structField": { "field": at } }, "outerReference": { "stepsOut": 1 } } })
}

#[test]
fn subqueries() {
    run(alike(|functions| {
        let same = functions.call("equal", "bool", &[field(3), outer(3)]);
        let greatest = aggregate(filter(table(), same.clone()), functions.declare("max"), "i64", field(0));
        let scalar = json!({ "subquery": { "scalar": { "input": greatest } } });
        let exists = json!({ "subquery": {
            "setPredicate": { "predicateOp": "PREDICATE_OP_EXISTS", "tuples": filter(table(), same) }
        } });
        let among = json!({ "subquery": { "inPredicate": {
            "needles": [field(2)], "haystack": select(below(table(), functions, 4), WIDTH, &[field(2)])
        } } });
        vec![
            ("a value".to_owned(), select(table(), WIDTH, &[field(0), scalar]), 2),
            ("EXISTS".to_owned(), filter(table(), exists), WIDTH),
            ("IN".to_owned(), filter(table(), among), WIDTH),
        ]
    }));
}

fn extended(kind: &str, detail: Json, inputs: &[Json]) -> Json {
    let mut detail = detail;
    detail["@type"] = format!("type.googleapis.com/crossing.{kind}").into();
    match inputs {
        [] => json!({ "extensionLeaf": { "detail": detail } }),
        [one] => json!({ "extensionSingle": { "input": one, "detail": detail } }),
        several => json!({ "extensionMulti": { "inputs": several, "detail": detail } }),
    }
}

#[test]
fn extension_relations() {
    run(alike(|functions| {
        let read = |cte: u64| extended("CteRef", json!({ "cte": cte }), &[]);
        let twice = json!({ "cross": { "left": read(1), "right": read(2) } });
        let few = below(table(), functions, 3);
        let inner = extended(
            "MaterializedCte",
            json!({ "cte": 2 }),
            &[filter(read(1), functions.call("gt", "bool", &[field(0), literal("i64", 1)])), twice],
        );
        let cte = extended("MaterializedCte", json!({ "cte": 1 }), &[few, inner]);
        let first = extended(
            "DistinctOn",
            json!({
                "targets": [field(3)], "sorts": [{ "expr": field(0), "direction": "SORT_DIRECTION_DESC_NULLS_LAST" }]
            }),
            &[table()],
        );
        let is_x = functions.call("equal", "bool", &[field(3), literal("string", "x")]);
        let granted = extended("Granted", json!({ "condition": is_x }), &[table()]);
        vec![
            ("CTEs, one of the other".to_owned(), cte, 2 * WIDTH),
            ("DISTINCT ON".to_owned(), first, WIDTH),
            ("Granted".to_owned(), granted, WIDTH),
        ]
    }));
}

#[test]
fn expressions() {
    run(alike(|functions| {
        let one = |name: &str, functions: &mut Functions, args: &[Json]| functions.call(name, "bool", args);
        let mut exprs = Vec::new();
        for name in ["equal", "not_equal", "lt", "lte", "gt", "gte", "is_distinct_from", "is_not_distinct_from"] {
            exprs.push(one(name, functions, &[field(2), literal("i32", 2)]));
        }
        for (pattern, escape) in [("%", None), ("_", None), ("\\_", None), ("!_", Some("!")), ("\\_", Some("\\"))] {
            let mut like = one("like", functions, &[field(1), literal("string", pattern)]);
            if let Some(escape) = escape {
                like["scalarFunction"]["options"] = json!([{ "name": "compat_escape", "preference": [escape] }]);
            }
            exprs.push(like);
        }
        exprs.push(one("like", functions, &[field(1), field(1)]));
        let is_null = one("is_null", functions, &[field(3)]);
        let not_null = one("is_not_null", functions, &[field(3)]);
        exprs.push(one("or", functions, &[is_null.clone(), not_null.clone(), is_null.clone()]));
        exprs.push(one("not", functions, std::slice::from_ref(&is_null)));
        exprs.push(functions.call("coalesce", "string", &[field(3), literal("string", "it's \\ $1 ?")]));
        exprs.push(functions.call("upper", "string", &[field(3)]));
        exprs.push(functions.call("character_length", "i64", &[field(1)]));
        exprs.push(functions.call("multiply", "fp64", &[field(2), literal("fp64", 0.1)]));
        exprs.push(functions.call("subtract", "i64", &[literal("i64", -3), field(0)]));
        exprs.push(functions.call("divide", "fp64", &[field(2), literal("fp64", 3.0)]));
        exprs.push(json!({ "ifThen": {
            "ifs": [{ "if": is_null, "then": literal("i32", 1) }, { "if": not_null, "then": field(0) }]
        } }));
        exprs.push(
            json!({ "singularOrList": { "value": field(0), "options": [literal("i32", 1), literal("i32", 9)] } }),
        );
        exprs.push(cast(field(0), "fp64"));
        exprs.push(cast(field(0), "string"));
        exprs.push(json!({ "literal": { "null": nullable_type("date") } }));
        exprs.push(cast(literal("string", "2024-02-29"), "date"));
        let width = exprs.len();
        vec![("each".to_owned(), select(table(), WIDTH, &exprs), width)]
    }));
}

#[test]
fn rows_of_the_plans_own() {
    run(alike(|_| {
        let values = |rows: Json| {
            json!({ "read": {
                "baseSchema": { "names": ["a", "b"], "struct": { "types": [nullable_type("i64"), nullable_type("string")] } },
                "virtualTable": { "expressions": rows }
            } })
        };
        let row = |a: Json, b: &str| json!({ "fields": [a, literal("string", b)] });
        let null = json!({ "literal": { "null": nullable_type("i64") } });
        vec![
            ("two".to_owned(), values(json!([row(literal("i64", 1), "it's"), row(null, "\\")])), 2),
            ("none".to_owned(), values(json!([])), 2),
        ]
    }));
}

/// `CAST(name AS BIGINT)` fails on a row that is hidden, wherever in a plan it is.
#[test]
fn nothing_fails_on_a_hidden_row() {
    run(async {
        let mut both = Both::over(Some(VISIBLE)).await;
        let mut functions = Functions::default();
        let number = || cast(field(1), "i64");
        let is_two = functions.call("equal", "bool", &[number(), literal("i64", "2")]);
        let on = functions.call("equal", "bool", &[cast(field(WIDTH + 1), "i64"), field(0)]);
        let within = json!({ "subquery": { "inPredicate": {
            "needles": [field(0)], "haystack": select(table(), WIDTH, &[number()])
        } } });
        let least = aggregate(table(), functions.declare("min"), "i64", number());
        let joined = json!({ "cross": { "left": table(), "right": table() } });
        let joined_on = functions.call("equal", "bool", &[cast(field(WIDTH + 1), "i64"), cast(field(1), "i64")]);
        for (of, relation, width) in [
            ("a filter", filter(table(), is_two), WIDTH),
            ("a join", join("INNER", table(), table(), Some(&on)), 2 * WIDTH),
            ("a semi join", join("LEFT_SEMI", table(), table(), Some(&on)), WIDTH),
            ("a filter over a join", filter(joined, joined_on), 2 * WIDTH),
            ("a subquery", filter(table(), within), WIDTH),
            ("an aggregate", least, 1),
            ("an order", sort(select(table(), WIDTH, &[number()]), &[(0, "ASC_NULLS_LAST")]), 1),
        ] {
            assert!(both.read(of, relation, width, &functions, false).await > 0, "{of}");
        }
    });
}

#[test]
fn plans_a_real_client_sent() {
    run(async {
        let mut both = Both::over(Some(VISIBLE)).await;
        for name in ["scan", "agg", "cte", "in_like_case", "limit_sort", "project_filter", "window"] {
            let plan = plans::fixture(name).to_string().replace("[\"db\",\"main\"", "[\"d\",\"main\"");
            let plan: Json = serde_json::from_str(&plan).unwrap();
            let there = both.there.alone(1, &plan).await.unwrap();
            let here = both.here.alone(1, &plan).await.unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(said(&here, false), said(&there, false), "{name}");
        }
    });
}
