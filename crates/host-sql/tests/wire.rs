//! SQL a client sends, as `QUERY` and `EXEC`.

mod asking;

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::arrow::array::{Array, Int64Array};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::display::array_value_to_string;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_common::context::Context;
use n6k_fusion_common::memory::{ClientMemory, Reservation, ServerMemory};
use n6k_fusion_common::wire;
use n6k_fusion_common::wire::plan::{Slice, Work};
use n6k_fusion_core::Core;
use n6k_fusion_crossing::frame::*;
use n6k_fusion_host_sql::Planner;
use n6k_fusion_protocol::plan;
use n6k_fusion_protocol::provider::{Error, GrantSpec, Provider};
use n6k_fusion_scan::{Expr, Inserter, Scanned, ScannedRows, Source, SourceTable};
use n6k_fusion_serving::event::{Events, Kind, Outcome};
use n6k_fusion_serving::places::Parallel;
use n6k_fusion_serving::served::Served;
use n6k_fusion_serving::sql::{Planned, Sql, SqlDialect};
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{Memory, Row, batch, everything, holding, info, items, open_to_all, row};
use n6k_fusion_testing::{assert_memory_released, run, run_paused, serving, serving_by, serving_within};
use rmpv::Value;
use serde_json::{Value as Json, json};

use asking::{answer, ask, joined, query, refused};

fn three() -> Vec<Row> {
    vec![row(1, "a", 1.0, "x"), row(2, "b", 2.0, "y"), row(3, "c", 3.0, "x")]
}

async fn granted(memory: &Arc<Memory>, grants: Vec<GrantSpec>) -> Arc<dyn Provider> {
    let provider = Scanned::new(Arc::clone(memory) as _);
    assert_eq!(provider.set_grants(grants).await.unwrap(), []);
    Arc::new(provider)
}

fn control(client: &mut Client, id: i64, frame_type: i64, rest: Vec<(&str, Value)>) {
    client.send([vec![("t", frame_type.into()), ("id", id.into()), ("ns", 1.into())], rest].concat(), &[]);
}

fn numbers(batches: &[RecordBatch]) -> Vec<i64> {
    let column = |batch: &RecordBatch| batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec();
    batches.iter().flat_map(column).collect()
}

#[test]
fn query_gives_named_columns_of_the_catalog_it_is_asked_of() {
    run(async {
        let served = serving([("a", holding(&three())), ("b", holding(&[row(9, "z", 1.0, "x")]))]);
        let mut client = joined(&served, &["a", "b"]).await;
        let rows = query(&mut client, "SELECT id AS n, name FROM items ORDER BY id").await;
        assert_eq!(numbers(&rows), [1, 2, 3]);
        let schema = rows[0].schema();
        assert_eq!(schema.fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(), ["n", "name"]);

        ask(&mut client, (2, 1), OP_QUERY, "SELECT id FROM items");
        assert_eq!(numbers(&answer(&mut client, (2, 1)).await.unwrap().0), [9]);
        assert_eq!(numbers(&query(&mut client, "SELECT id FROM b.main.items").await), [9]);
        assert_eq!(numbers(&query(&mut client, "SELECT id FROM items WHERE false").await), [0; 0]);
    });
}

/// On no session.
async fn bare(client: &mut Client, op: i64, sql: &str) -> asking::Answer {
    ask(client, (0, 1), op, sql);
    answer(client, (0, 1)).await
}

#[test]
fn sql_needs_no_session() {
    run(async {
        let mut client = joined(&serving([]), &[]).await;
        client.send(vec![("t", FT_REQ.into()), ("id", 1.into()), ("op", OP_CATALOG_LIST.into())], &[]);
        assert_eq!(client.recv().await.0.get("catalogs").and_then(Value::as_array).map(Vec::len), Some(0));
        assert_eq!(client.recv().await.0.frame_type(), FT_RESP_END);

        for (sql, gives) in
            [("SELECT 1", vec![1]), ("SELECT * FROM range(3)", vec![0, 1, 2]), ("SELECT unnest([4, 5])", vec![4, 5])]
        {
            assert_eq!(numbers(&bare(&mut client, OP_QUERY, sql).await.unwrap().0), gives, "{sql}");
        }
        for (op, sql) in [(OP_QUERY, "SELECT * FROM items"), (OP_EXEC, "DELETE FROM items")] {
            let (_, message) = bare(&mut client, op, sql).await.map(|_| ()).unwrap_err();
            assert!(message.contains("the table items"), "{sql}: {message}");
        }
        bare(&mut client, OP_QUERY, "SELECT current_database()").await.map(|_| ()).unwrap_err();
    });
}

#[test]
fn sql_on_no_session_names_its_tables_in_full() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", granted(&memory, everything()).await)]);
        let mut client = joined(&served, &["db"]).await;
        let (rows, _) = bare(&mut client, OP_QUERY, "SELECT id FROM db.main.items ORDER BY id").await.unwrap();
        assert_eq!(numbers(&rows), [1, 2, 3]);
        bare(&mut client, OP_QUERY, "SELECT id FROM items").await.map(|_| ()).unwrap_err();
        let (_, end) = bare(&mut client, OP_EXEC, "DELETE FROM db.main.items WHERE id = 1").await.unwrap();
        assert_eq!(end.int("rowcount"), Some(1));
        assert_eq!(numbers(&query(&mut client, "SELECT id FROM items ORDER BY id").await), [2, 3]);
    });
}

#[test]
fn sql_on_no_session_takes_credit_and_is_cancelled() {
    run(async {
        let served = serving([("db", holding(&many()))]);
        let mut client = joined(&served, &[]).await;
        ask(&mut client, (0, 1), OP_QUERY, "SELECT id FROM db.main.items");
        take_chunks(&mut client, DEFAULT_BATCH_CREDITS as usize).await;
        client.send(vec![("t", FT_CREDIT.into()), ("id", 1.into()), ("n", 2.into())], &[]);
        take_chunks(&mut client, 2).await;
        client.send(vec![("t", FT_CANCEL.into()), ("id", 1.into())], &[]);
        let (end, _) = client.recv().await;
        assert_eq!((end.frame_type(), end.int("id"), end.bool("cancelled")), (FT_RESP_END, Some(1), Some(true)));
        assert!(end.get("ns").is_none());
    });
}

#[test]
fn nothing_else_runs_on_no_session() {
    run(async {
        let served = serving([("db", holding(&three()))]);
        let mut client = joined(&served, &[]).await;
        for op in [OP_SCHEMA_LIST, OP_TABLES_LIST, OP_TABLE_SCHEMA, OP_HAS_FUNCTION, OP_SUPPORTS, OP_RPC_SCALAR] {
            client.send(vec![("t", FT_REQ.into()), ("id", 1.into()), ("op", op.into())], &[]);
            let (header, _) = client.recv().await;
            assert_eq!(header.frame_type(), FT_ERR);
            assert!(header.get("ns").is_none() && header.str("exception_message").unwrap().contains("not open"));
        }
        assert_eq!(client.open(1, "").await.frame_type(), FT_OPEN_ERR);
        assert!(served.add("", Vec::new()).is_err());
    });
}

/// The functions and the relations of crossing's own that the plan of `sql` names.
async fn said(sql: &str) -> (Vec<String>, Vec<String>) {
    let core = Core::new(vec![("db".to_owned(), holding(&three()))]);
    let Ok(Planned { work: Work::Read(mut plan), .. }) =
        Planner.plan(sql, SqlDialect::DuckDb, &core, &[], Some("db")).await
    else {
        panic!("{sql}")
    };
    let uses = plan::walk(&mut plan, |_| {}).unwrap();
    let own = uses.relations.into_iter().filter(|name| name.starts_with("crossing.")).collect();
    (uses.functions.iter().map(|name| name.split(':').next().unwrap().to_owned()).collect(), own)
}

#[test]
fn plans_say_things_as_the_protocol_does() {
    run(async {
        assert_eq!(said("SELECT id // 2 FROM items").await, (vec!["divide_int".to_owned()], vec![]));
        let (functions, own) = said("SELECT id, unnest([id, 7]) FROM items").await;
        assert!(functions.contains(&"unnest".to_owned()), "{functions:?}");
        assert_eq!(own, [""; 0]);
        for (sql, expected) in [
            ("SELECT * FROM range(3)", vec!["crossing.Series"]),
            ("SELECT * FROM items a POSITIONAL JOIN items b", vec!["crossing.PositionalJoin"]),
            ("SELECT * FROM items a ASOF JOIN items b ON a.id >= b.id", vec!["crossing.AsOfJoin"]),
            ("SELECT * FROM items USING SAMPLE 2 ROWS", vec!["crossing.Sample"]),
            ("SELECT * FROM items TABLESAMPLE 10 PERCENT", vec!["crossing.Sample"]),
            ("SELECT DISTINCT ON (cat) * FROM items ORDER BY cat, id", vec!["crossing.DistinctOn"]),
            (
                "WITH m AS MATERIALIZED (SELECT id FROM items) SELECT * FROM m a, m b",
                vec!["crossing.MaterializedCte", "crossing.CteRef"],
            ),
        ] {
            assert_eq!(said(sql).await.1, expected, "{sql}");
        }
    });
}

/// The work of `sql`, said as a client says it and read again.
async fn sent_and_read(core: &Core, sql: &str) -> Result<Work, String> {
    let work = Planner.plan(sql, SqlDialect::DuckDb, core, &[], Some("db")).await.map_err(|e| e.message)?.work;
    let declared = match &work {
        Work::Read(plan) => plan.extensions.clone(),
        Work::Write(written) => written.declared.clone(),
    };
    let said = wire::plan::said(vec![Slice { id: 0, work }], declared).map_err(|e| e.message)?.to_string();
    let mut slices = wire::plan::parse(&said).map_err(|e| format!("{}: {said}", e.message))?;
    Ok(slices.remove(0).work)
}

#[test]
fn numbers_json_has_none_for_are_sent() {
    run(async {
        let rows = [row(1, "a", 1.0, "x"), row(2, "b", f64::INFINITY, "y"), row(3, "c", f64::NEG_INFINITY, "x")];
        let mut wrong = Vec::new();
        for number in ["'inf'::DOUBLE", "'-inf'::DOUBLE", "'nan'::DOUBLE", "1e999", "-1e999", "2.3636507977497114"] {
            for sql in [
                format!("SELECT id FROM items WHERE price >= {number}"),
                format!("SELECT DISTINCT ON (price >= {number}) id FROM items ORDER BY price >= {number}, id"),
                format!("SELECT id FROM items, (VALUES ({number})) v(x) WHERE price >= x"),
            ] {
                let core = Core::new(vec![("db".to_owned(), holding(&rows))]);
                let Ok(Planned { work: Work::Read(plan), .. }) =
                    Planner.plan(&sql, SqlDialect::DuckDb, &core, &[], Some("db")).await
                else {
                    wrong.push(format!("{sql}: not planned"));
                    continue;
                };
                let read = async |plan| {
                    let mut transaction = core.begin(true).await.unwrap();
                    let batches: Vec<RecordBatch> = transaction
                        .read(plan)
                        .await
                        .map_err(|e| e.message)?
                        .batches
                        .try_collect()
                        .await
                        .map_err(|e| e.message)?;
                    Ok::<_, String>(numbers(&batches))
                };
                let own = read(*plan).await;
                let sent = match sent_and_read(&core, &sql).await {
                    Ok(Work::Read(plan)) => read(*plan).await,
                    Ok(Work::Write(_)) => panic!("a write"),
                    Err(e) => Err(e),
                };
                if own.is_err() || own != sent {
                    wrong.push(format!("{sql}: {own:?} is sent as {sent:?}"));
                }
            }
            let core = Core::new(vec![("db".to_owned(), holding(&rows))]);
            let sql = format!("UPDATE items SET price = {number} WHERE id = 1");
            match sent_and_read(&core, &sql).await {
                Ok(Work::Write(written)) => {
                    let own = Planner.plan(&sql, SqlDialect::DuckDb, &core, &[], Some("db")).await;
                    let Ok(Planned { work: Work::Write(own), .. }) = own else { panic!("a read") };
                    if own.write.values != written.write.values {
                        wrong.push(format!("{sql}: {:?} is sent as {:?}", own.write.values, written.write.values));
                    }
                }
                Ok(Work::Read(_)) => panic!("a read"),
                Err(e) => wrong.push(format!("{sql}: {e}")),
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    });
}

fn unnested(args: Json, expressions: Json) -> Json {
    let number = json!({ "i64": { "nullability": "NULLABILITY_NULLABLE" } });
    let read = json!({ "read": {
        "baseSchema": { "names": ["id"], "struct": { "types": [number], "nullability": "NULLABILITY_REQUIRED" } },
        "namedTable": { "names": ["main", "items"] }
    } });
    let call = json!({ "scalarFunction": {
        "functionReference": 1, "outputType": number, "arguments": [{ "value": args }]
    } });
    let all: Vec<Json> = std::iter::once(call).chain(expressions.as_array().unwrap().iter().cloned()).collect();
    json!({
        "extensions": [{ "extensionFunction": { "functionAnchor": 1, "name": "unnest" } }],
        "relations": [{ "root": { "names": ["id", "n"], "input": { "extensionSingle": {
            "detail": { "@type": "type.googleapis.com/crossing.Slice" },
            "input": { "project": { "input": read, "expressions": all } }
        } } } }]
    })
}

/// As DuckDB writes one: the elements come after the columns of the input.
#[test]
fn an_unnest_in_a_clients_plan() {
    run(async {
        let served = serving([("db", holding(&three()))]);
        let mut client = joined(&served, &["db"]).await;
        let value = |n: &str| json!({ "literal": { "i64": n } });
        let list = json!({ "literal": { "list": { "values": [{ "i64": "4" }, { "i64": "5" }] } } });
        let rows = client.alone(1, &unnested(list, json!([]))).await.unwrap();
        assert_eq!(rows.iter().map(RecordBatch::num_columns).collect::<Vec<_>>(), vec![2; rows.len()]);
        assert_eq!(numbers(&rows), [1, 1, 2, 2, 3, 3]);

        let refused = client.alone(1, &unnested(value("4"), json!([]))).await.unwrap_err();
        assert!(refused.contains("unnest takes a list"), "{refused}");
        client.still_answers().await;
    });
}

fn sliced(input: Json, names: &[&str], functions: &[&str]) -> Json {
    let declared = functions
        .iter()
        .enumerate()
        .map(|(at, name)| json!({ "extensionFunction": { "functionAnchor": at, "name": name } }));
    json!({ "extensions": declared.collect::<Vec<_>>(), "relations": [{ "root": { "names": names, "input": {
        "extensionSingle": { "detail": { "@type": "type.googleapis.com/crossing.Slice" }, "input": input }
    } } }] })
}

/// `values` as the rows of a table of its own.
fn given(names: &[&str], types: Json, values: Json) -> Json {
    let rows = values.as_array().unwrap().iter().map(|row| json!({ "fields": row })).collect::<Vec<_>>();
    json!({ "read": {
        "baseSchema": { "names": names, "struct": { "types": types, "nullability": "NULLABILITY_REQUIRED" } },
        "virtualTable": { "expressions": rows }
    } })
}

fn detail(name: &str, says: Json) -> Json {
    let mut detail = says;
    detail["@type"] = format!("type.googleapis.com/crossing.{name}").into();
    detail
}

/// Which no client sends of itself today.
#[test]
fn a_pivot_in_a_clients_plan() {
    run(async {
        let mut client = joined(&serving([("db", holding(&three()))]), &["db"]).await;
        let (number, text) = (
            json!({ "i64": { "nullability": "NULLABILITY_NULLABLE" } }),
            json!({ "string": { "nullability": "NULLABILITY_NULLABLE" } }),
        );
        let list = |of: &Json| json!({ "list": { "type": of, "nullability": "NULLABILITY_NULLABLE" } });
        let numbers = |of: &[i64]| json!({ "literal": { "list": { "values": of.iter().map(|n| json!({ "i64": n.to_string() })).collect::<Vec<_>>() } } });
        let names = |of: &[&str]| json!({ "literal": { "list": { "values": of.iter().map(|n| json!({ "string": n })).collect::<Vec<_>>() } } });
        let input = given(
            &["g", "n", "s", "of"],
            json!([number, list(&number), list(&number), list(&text)]),
            json!([
                [{ "literal": { "i64": "1" } }, numbers(&[5, 6]), numbers(&[50, 60]), names(&["b", "a"])],
                [{ "literal": { "i64": "2" } }, numbers(&[7, 8]), numbers(&[70, 80]), names(&["a", "other"])],
            ]),
        );
        let says = json!({
            "groupCount": 1,
            "pivotValues": ["a", "b"],
            "empty": [{ "literal": { "i64": "0" } }, { "literal": { "null": number } }],
            "types": vec![number.clone(); 5]
        });
        let pivot = |says: Json| json!({ "extensionSingle": { "detail": detail("Pivot", says), "input": input } });
        let columns = ["g", "a_n", "a_s", "b_n", "b_s"];
        let rows = client.alone(1, &sliced(pivot(says.clone()), &columns, &[])).await.unwrap();
        let text =
            |row: usize| (0..5).map(|at| array_value_to_string(rows[0].column(at), row).unwrap()).collect::<Vec<_>>();
        assert_eq!([text(0), text(1)], [["1", "6", "60", "5", "50"], ["2", "7", "70", "0", ""]]);

        for (key, value) in [("groupCount", json!(2)), ("types", json!([])), ("empty", json!([]))] {
            let mut says = says.clone();
            says[key] = value;
            client.alone(1, &sliced(pivot(says), &columns, &[])).await.unwrap_err();
        }
        client.still_answers().await;
    });
}

#[test]
fn what_says_no_join_or_sample_there_is() {
    run(async {
        let mut client = joined(&serving([("db", holding(&three()))]), &["db"]).await;
        let number = json!({ "i64": { "nullability": "NULLABILITY_NULLABLE" } });
        let one = given(&["n"], json!([number]), json!([[{ "literal": { "i64": "1" } }]]));
        let single =
            |name: &str, says: Json| json!({ "extensionSingle": { "detail": detail(name, says), "input": one } });
        let multi = |name: &str, says: Json, inputs: usize| json!({ "extensionMulti": { "detail": detail(name, says), "inputs": vec![one.clone(); inputs] } });
        let field = |at: usize| json!({ "value": { "selection": { "directReference": { "structField": { "field": at } }, "rootReference": {} } } });
        let by = |arguments: Vec<Json>| {
            json!({ "scalarFunction": {
            "functionReference": 0, "outputType": { "bool": { "nullability": "NULLABILITY_NULLABLE" } }, "arguments": arguments
        } })
        };
        for (input, says) in [
            (single("Sample", json!({ "method": "System", "size": "-1", "percentage": true })), "sample"),
            (single("Sample", json!({ "method": "System", "size": "101", "percentage": true })), "sample"),
            (single("Sample", json!({ "method": "System", "size": "nan", "percentage": true })), "sample"),
            (single("Sample", json!({ "method": "Bernoulli", "size": "2", "percentage": false })), "sample"),
            (single("Sample", json!({ "method": "Other", "size": "2", "percentage": true })), "sample"),
            (multi("PositionalJoin", json!({}), 1), "two inputs"),
            (multi("PositionalJoin", json!({}), 3), "two inputs"),
            (multi("AsOfJoin", json!({ "type": "JOIN_TYPE_INNER" }), 2), "condition"),
            (
                multi("AsOfJoin", json!({ "type": "JOIN_TYPE_INNER", "expression": by(vec![field(0), field(0)]) }), 2),
                "compares nothing",
            ),
            (
                multi(
                    "AsOfJoin",
                    json!({ "type": "JOIN_TYPE_LEFT_MARK", "expression": by(vec![field(0), field(1)]) }),
                    2,
                ),
                "MARK",
            ),
            (single("Teleport", json!({})), "Teleport"),
        ] {
            let refused = client.alone(1, &sliced(input, &["n"], &["gte"])).await.unwrap_err();
            assert!(refused.contains(says), "{refused}");
        }
        client.still_answers().await;
    });
}

/// More rows than a client has credit for.
fn many() -> Vec<Row> {
    (0..40_000).map(|id| row(id, "n", 1.0, "x")).collect()
}

/// Takes the next `n` chunks.
async fn take_chunks(client: &mut Client, n: usize) {
    let mut taken = 0;
    while taken < n {
        taken += usize::from(client.recv().await.0.frame_type() == FT_RESP_CHUNK);
    }
}

#[test]
fn query_waits_for_credit_while_others_run() {
    run(async {
        let served = serving([("db", holding(&many()))]);
        let mut client = joined(&served, &["db"]).await;
        ask(&mut client, (1, 1), OP_QUERY, "SELECT id FROM items");
        take_chunks(&mut client, DEFAULT_BATCH_CREDITS as usize).await;

        ask(&mut client, (1, 2), OP_QUERY, "SELECT count(*) FROM items");
        assert_eq!(numbers(&answer(&mut client, (1, 2)).await.unwrap().0), [40_000]);

        control(&mut client, 1, FT_CREDIT, vec![("n", 2.into())]);
        take_chunks(&mut client, 2).await;

        control(&mut client, 1, FT_CANCEL, Vec::new());
        let (end, _) = client.recv().await;
        assert_eq!((end.frame_type(), end.int("id"), end.bool("cancelled")), (FT_RESP_END, Some(1), Some(true)));
        assert_eq!(
            query(&mut client, "SELECT id FROM items").await.iter().map(|b| b.num_rows()).sum::<usize>(),
            40_000
        );
    });
}

#[test]
fn an_id_may_be_used_again_once_it_is_answered() {
    run(async {
        let served = serving([("db", holding(&three()))]);
        let mut client = joined(&served, &["db"]).await;
        for _ in 0..500 {
            assert_eq!(numbers(&query(&mut client, "SELECT id FROM items WHERE id = 1").await), [1]);
            refused(&mut client, OP_QUERY, "SELECT * FROM nope").await;
        }
    });
}

#[test]
fn writes_are_saved_before_they_are_answered() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", granted(&memory, everything()).await)]);
        let mut client = joined(&served, &["db"]).await;
        ask(&mut client, (1, 1), OP_EXEC, "DELETE FROM items WHERE cat = 'x'");
        let (rows, end) = answer(&mut client, (1, 1)).await.unwrap();
        assert_eq!((rows.len(), end.int("rowcount")), (0, Some(2)));
        assert_eq!(memory.stored(), [three()[1].clone()]);

        let count = query(&mut client, "INSERT INTO items VALUES (7, 'g', 7.0, 'z')").await;
        assert_eq!((numbers(&count), count[0].schema().field(0).name().as_str()), (vec![1], "Count"));
        assert_eq!(memory.stored().len(), 2);
    });
}

#[test]
fn grants_hold() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let grants = vec![GrantSpec::new("main", "items", "select", Some("cat = $cat"))];
        let served = serving([("db", granted(&memory, grants).await)]);
        let context: Context = Arc::new([("cat".to_owned(), "y".into())].into());
        let mut client = Client::with_sql(&served, context, &["db"], Arc::new(Planner)).await;
        assert_eq!(numbers(&query(&mut client, "SELECT id FROM items").await), [2]);
        for op in [OP_QUERY, OP_EXEC] {
            let (kind, _) = refused(&mut client, op, "DELETE FROM items").await;
            assert_eq!(kind, "PermissionException");
        }
        let (kind, _) = refused(&mut client, OP_QUERY, "SELECT * FROM hidden").await;
        assert_eq!(kind, "PermissionException");
        assert_eq!(memory.stored(), three());
    });
}

#[test]
fn what_is_not_served_is_refused() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", granted(&memory, everything()).await)]);
        let mut client = joined(&served, &["db"]).await;
        for (sql, says) in [
            (
                "SELECT * FROM (SELECT id FROM items ORDER BY id) a
                 POSITIONAL JOIN LATERAL (SELECT name FROM items ORDER BY id) b",
                "LATERAL",
            ),
            ("SELECT * FROM items a OUTER APPLY (SELECT 1) b", "OUTER APPLY"),
            ("FROM items", "FROM without a SELECT"),
            ("SELECT id FROM (FROM items)", "FROM without a SELECT"),
            ("SELECT id | 1 & 2 FROM items", "parentheses"),
            ("INSERT INTO items DEFAULT VALUES RETURNING id", ""),
            ("ATTACH 'n6k://elsewhere' AS up (TYPE n6k)", "ATTACH"),
            ("ATTACH IF NOT EXISTS 'n6k://elsewhere' AS up (TYPE n6k)", "ATTACH"),
            ("DETACH up", "DETACH"),
            ("CREATE OR REPLACE SECRET s (TYPE n6k, TOKEN 'sesame', SCOPE 'x')", "CREATE SECRET"),
            ("CREATE SECRET (TYPE n6k, TOKEN 'sesame')", "CREATE SECRET"),
            ("CREATE TABLE t (a INT)", ""),
            ("DROP TABLE items", ""),
            ("COPY items TO '/tmp/x.csv'", ""),
            ("DELETE FROM items; DELETE FROM items", "one statement"),
            ("BEGIN", ""),
            ("", "no statement"),
        ] {
            for op in [OP_QUERY, OP_EXEC] {
                let (_, message) = refused(&mut client, op, sql).await;
                assert!(message.contains(says) && !message.contains("sesame"), "{sql}: {message}");
            }
        }
        let (_, message) = refused(&mut client, OP_EXEC, "SELECT 1").await;
        assert!(message.contains("QUERY"), "{message}");
        control(&mut client, 1, FT_REQ, vec![("op", OP_QUERY.into())]);
        assert!(answer(&mut client, (1, 1)).await.map(|_| ()).unwrap_err().1.contains("needs sql"));
        assert_eq!(memory.stored(), three());

        // It is an alias if it is said to be one.
        let named = "SELECT positional.id FROM items AS positional JOIN items b ON positional.id = b.id";
        assert_eq!(query(&mut client, named).await.iter().map(|rows| rows.num_rows()).sum::<usize>(), 3);
    });
}

/// Its rows, each as its values joined by `|`, and before them the columns' names.
async fn told(client: &mut Client, sql: &str) -> Vec<String> {
    let batches = query(client, sql).await;
    let schema = batches.first().expect("a batch of no rows at the least").schema();
    let names = schema.fields().iter().map(|field| field.name().clone()).collect::<Vec<_>>().join("|");
    let text = |batch: &RecordBatch, i| {
        let value = |column: &Arc<dyn Array>| match column.is_null(i) || *column.data_type() == DataType::Null {
            true => "NULL".to_owned(),
            false => array_value_to_string(column, i).unwrap(),
        };
        batch.columns().iter().map(value).collect::<Vec<_>>().join("|")
    };
    let rows = batches.iter().flat_map(|batch| (0..batch.num_rows()).map(move |i| text(batch, i)));
    std::iter::once(names).chain(rows).collect()
}

fn with_nulls() -> Vec<Row> {
    let mut rows = three();
    rows.push((4, None, None, None));
    rows
}

#[test]
fn positional_joins_pair_rows_by_their_order() {
    run(async {
        let served = serving([("db", holding(&with_nulls()))]);
        let mut client = joined(&served, &["db"]).await;
        let ids = "(SELECT id FROM items ORDER BY id DESC) a";
        for (sql, expected) in [
            // As `ui` joins the fields of a chart.
            (
                r#"SELECT * FROM (SELECT "x" FROM (SELECT name FROM items ORDER BY id) AS _r("x")) POSITIONAL JOIN (SELECT "y" FROM (SELECT price FROM items ORDER BY id DESC) AS _r("y"))"#
                    .to_owned(),
                &["x|y", "a|NULL", "b|3.0", "c|2.0", "NULL|1.0"][..],
            ),
            (
                format!("SELECT * FROM {ids} POSITIONAL JOIN (SELECT name FROM items WHERE id < 3 ORDER BY id) b"),
                &["id|name", "4|a", "3|b", "2|NULL", "1|NULL"],
            ),
            (
                format!("SELECT * FROM (SELECT name FROM items WHERE id < 3 ORDER BY id) b POSITIONAL JOIN {ids}"),
                &["name|id", "a|4", "b|3", "NULL|2", "NULL|1"],
            ),
            (
                format!(
                    "SELECT * FROM (SELECT 7 AS one) o POSITIONAL JOIN (SELECT id AS n FROM items ORDER BY id LIMIT 2) c
                     POSITIONAL JOIN {ids}"
                ),
                &["one|n|id", "7|1|4", "NULL|2|3", "NULL|NULL|2", "NULL|NULL|1"],
            ),
            (
                "SELECT * FROM (SELECT count(*) AS n FROM items) a POSITIONAL JOIN (SELECT max(id) AS m FROM items) b"
                    .to_owned(),
                &["n|m", "4|4"],
            ),
            (
                format!("SELECT a.id, b.id FROM {ids} POSITIONAL JOIN (SELECT id FROM items ORDER BY id) b WHERE a.id > 1"),
                &["id|id", "4|1", "3|2", "2|3"],
            ),
            // NULLs are last, whichever way.
            (
                format!("SELECT * FROM {ids} POSITIONAL JOIN (SELECT id AS n FROM items ORDER BY price DESC) b"),
                &["id|n", "4|3", "3|2", "2|1", "1|4"],
            ),
            (
                format!("SELECT * FROM {ids} POSITIONAL JOIN (SELECT id AS n FROM items ORDER BY id LIMIT 2 OFFSET 1) b"),
                &["id|n", "4|2", "3|3", "2|NULL", "1|NULL"],
            ),
            (
                format!(
                    "SELECT * FROM {ids} POSITIONAL JOIN
                     (SELECT n FROM (SELECT id AS n FROM items ORDER BY id DESC LIMIT 3) WHERE n <> 3) b"
                ),
                &["id|n", "4|4", "3|2", "2|NULL", "1|NULL"],
            ),
            (
                format!(
                    "WITH l AS (SELECT name FROM items ORDER BY id)
                     SELECT id, name, price FROM {ids} POSITIONAL JOIN l JOIN (SELECT id AS i, price FROM items) p ON p.i = id
                     ORDER BY id"
                ),
                &["id|name|price", "1|NULL|1.0", "2|c|2.0", "3|b|3.0", "4|a|NULL"],
            ),
            (
                format!("SELECT * FROM ({ids} POSITIONAL JOIN (SELECT id AS n FROM items ORDER BY id) b) WHERE n = 2"),
                &["id|n", "3|2"],
            ),
        ] {
            assert_eq!(told(&mut client, &sql).await, expected, "{sql}");
        }
    });
}

#[test]
fn positional_joins_reach_several_catalogs() {
    run(async {
        let served = serving([("a", holding(&three())), ("b", holding(&[row(9, "z", 1.0, "x")]))]);
        let mut client = joined(&served, &["a", "b"]).await;
        let sql = "SELECT a.id, n FROM (SELECT id FROM a.main.items ORDER BY id) a
                   POSITIONAL JOIN (SELECT id AS n FROM b.main.items ORDER BY id) b";
        assert_eq!(told(&mut client, sql).await, ["id|n", "1|9", "2|NULL", "3|NULL"]);
    });
}

#[test]
fn what_duckdb_writes_is_read_as_it_reads_it() {
    run(async {
        let served = serving([("db", holding(&with_nulls()))]);
        let mut client = joined(&served, &["db"]).await;
        let few = "(SELECT id FROM items WHERE id > 2)";
        for (sql, expected) in [
            (
                format!("SELECT id, name FROM items a SEMI JOIN {few} b ON a.id = b.id ORDER BY id"),
                &["id|name", "3|c", "4|NULL"][..],
            ),
            (format!("SELECT id FROM items SEMI JOIN {few} b USING (id) ORDER BY id"), &["id", "3", "4"]),
            (format!("SELECT id FROM items a ANTI JOIN {few} b ON a.id = b.id ORDER BY id"), &["id", "1", "2"]),
            (format!("SELECT id FROM items ANTI JOIN {few} b USING (id) ORDER BY id"), &["id", "1", "2"]),
            ("SELECT NULL AS n".to_owned(), &["n", "NULL"]),
            ("SELECT NULL AS n, id FROM items WHERE id = 1".to_owned(), &["n|id", "NULL|1"]),
            ("SELECT id FROM items WHERE id = 1 UNION ALL SELECT NULL ORDER BY id".to_owned(), &["id", "1", "NULL"]),
            ("SELECT coalesce(NULL, id) AS i FROM items WHERE id = 1".to_owned(), &["i", "1"]),
            ("SELECT id FROM items ORDER BY price DESC LIMIT 1".to_owned(), &["id", "3"]),
            ("FROM items SELECT id ORDER BY id LIMIT 1".to_owned(), &["id", "1"]),
        ] {
            assert_eq!(told(&mut client, &sql).await, expected, "{sql}");
        }
    });
}

#[test]
fn a_row_of_defaults_is_inserted() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", granted(&memory, everything()).await)]);
        let mut client = joined(&served, &["db"]).await;
        ask(&mut client, (1, 1), OP_EXEC, "INSERT INTO items DEFAULT VALUES");
        assert_eq!(answer(&mut client, (1, 1)).await.unwrap().1.int("rowcount"), Some(1));
        assert_eq!(memory.stored()[0], (0, None, None, None));
        refused(&mut client, OP_EXEC, "INSERT INTO nope DEFAULT VALUES").await;

        let memory = Arc::new(Memory::new(&three()));
        let only_read = vec![GrantSpec::everything("select", None)];
        let served = serving([("db", granted(&memory, only_read).await)]);
        let mut client = joined(&served, &["db"]).await;
        let (kind, message) = refused(&mut client, OP_EXEC, "INSERT INTO items DEFAULT VALUES").await;
        assert_eq!(kind, "PermissionException", "{message}");
        assert_eq!(memory.stored(), three());
    });
}

async fn survives(sql: &str) {
    let served = serving([("db", holding(&three()))]);
    let mut client = joined(&served, &["db"]).await;
    ask(&mut client, (1, 1), OP_QUERY, sql);
    let answered = answer(&mut client, (1, 1)).await;
    if let Err((_, message)) = answered {
        assert!(!message.contains("failed on this statement"), "{message}");
    }
    client.still_answers().await;
}

#[test]
fn survives_nested_parentheses() {
    run(survives(&format!("SELECT {}1{}", "(".repeat(20_000), ")".repeat(20_000))));
}

#[test]
fn survives_a_long_sum() {
    run(survives(&format!("SELECT 1{}", " + 1".repeat(20_000))));
}

#[test]
fn survives_a_long_condition() {
    run(survives(&format!("SELECT id FROM items WHERE id = 1{}", " OR id = 2".repeat(20_000))));
}

#[test]
fn survives_nested_not() {
    run(survives(&format!("SELECT {} true", "NOT ".repeat(20_000))));
}

#[test]
fn survives_a_long_union() {
    run(survives(&format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(5_000))));
}

#[test]
fn survives_a_long_chain_of_casts() {
    run(survives(&format!("SELECT 1{}", "::BIGINT".repeat(20_000))));
}

#[test]
fn survives_a_long_join() {
    run(survives(&format!("SELECT 1 FROM items{}", " CROSS JOIN items".repeat(2_000))));
}

#[test]
fn survives_a_long_positional_join() {
    run(survives(&format!("SELECT 1 FROM (SELECT 1 AS a) t{}", " POSITIONAL JOIN (SELECT 1 AS a) t".repeat(2_000))));
}

/// As many as are not refused for their number.
#[test]
fn survives_positional_joins_of_joins() {
    let two = " POSITIONAL JOIN (SELECT 1) CROSS JOIN (SELECT 1)";
    run(survives(&format!("SELECT 1 FROM (SELECT 1){}", two.repeat(60))));
}

#[test]
fn survives_a_long_union_with_commas() {
    run(survives(&format!("SELECT 1, 2{}", " UNION ALL SELECT 1, 2".repeat(5_000))));
}

#[test]
fn long_sql_runs() {
    run(async {
        let memory = Arc::new(Memory::new(&three()));
        let served = serving([("db", granted(&memory, everything()).await)]);
        let mut client = joined(&served, &["db"]).await;
        for sql in [
            format!("SELECT 1{}", " + 1".repeat(100)),
            format!("SELECT id FROM items WHERE id = 1{}", " OR id = 2".repeat(100)),
            format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(100)),
            format!("SELECT 1{}", "::BIGINT".repeat(100)),
        ] {
            query(&mut client, &sql).await;
        }
        let rows: Vec<String> = (10..3_010).map(|id| format!("({id}, 'n', -1.0, 'x')")).collect();
        query(&mut client, &format!("INSERT INTO items VALUES {}", rows.join(", "))).await;
        assert_eq!(memory.stored().len(), 3_003);
    });
}

#[test]
fn survives_an_open_string() {
    run(survives("SELECT '"));
}

#[test]
fn memory_is_the_connections() {
    run_paused(async {
        let served = serving_within(ServerMemory::new(8 << 20, 1 << 20), [("db", holding(&three()))]);
        let mut client = joined(&served, &["db"]).await;
        let (kind, message) = refused(&mut client, OP_QUERY, &format!("SELECT '{}'", "a".repeat(600_000))).await;
        assert_eq!(kind, "OutOfMemoryException", "{message}");
        query(&mut client, "SELECT * FROM items").await;
        assert_memory_released(&served).await;
    });
}

#[test]
fn the_host_is_told() {
    run(async {
        let (events, mut told) = Events::new();
        let served = serving_by(Served::within(ServerMemory::default(), None, events), [("db", holding(&three()))]);
        let mut client = joined(&served, &["db"]).await;
        query(&mut client, "SELECT * FROM items").await;
        refused(&mut client, OP_QUERY, "SELECT * FROM nope").await;
        let mut said = Vec::new();
        for _ in 0..4 {
            let event = told.recv().await.unwrap();
            said.push((event.kind, event.verb, event.tables.len(), event.rows, event.outcome));
        }
        let statement = |verb, tables, rows, outcome| (Kind::Statement, verb, tables, rows, outcome);
        assert!(said.contains(&statement(Some("select"), 1, Some(3), Outcome::Ok)), "{said:?}");
        assert!(said.contains(&statement(None, 0, None, Outcome::Error)), "{said:?}");
        assert!(said.contains(&(Kind::Transaction, Some("commit"), 0, None, Outcome::Ok)), "{said:?}");
        assert!(said.contains(&(Kind::Transaction, Some("rollback"), 0, None, Outcome::Error)), "{said:?}");
    });
}

#[test]
fn a_dialect_may_be_asked_for() {
    const LAST: &str =
        "SELECT coalesce(x, 0) FROM (SELECT x FROM (VALUES (1), (NULL), (2)) t(x) ORDER BY x DESC LIMIT 1) s";
    run(async {
        let served = serving([("db", open_to_all(Memory::new(&[row(1, "a", 1.0, "x")])))]);
        let mut client = joined(&served, &["db"]).await;
        let mut asked = async |dialect: Option<Value>| {
            let header = [("t", FT_REQ.into()), ("ns", 1.into()), ("id", 1.into()), ("op", OP_QUERY.into())];
            let dialect = dialect.map(|dialect| ("dialect", dialect));
            client.send([header.to_vec(), vec![("sql", LAST.into())], Vec::from_iter(dialect)].concat(), &[]);
            answer(&mut client, (1, 1))
                .await
                .map(|(batches, _)| array_value_to_string(batches[0].column(0), 0).unwrap())
        };
        for (dialect, first) in
            [(None, "2"), (Some(Value::Nil), "2"), (Some("duckdb".into()), "2"), (Some("datafusion".into()), "0")]
        {
            assert_eq!(asked(dialect.clone()).await.unwrap(), first, "{dialect:?}");
        }
        for dialect in [Value::from("mysql"), Value::from(1)] {
            let (kind, message) = asked(Some(dialect)).await.unwrap_err();
            assert_eq!(kind, "InvalidInputException");
            assert!(message.contains("dialect"), "{message}");
        }
    });
}

#[test]
fn without_a_planner_neither_is_served() {
    run(async {
        let mut client = Client::new(&serving([("db", holding(&three()))]), &["db"]).await;
        for op in [OP_QUERY, OP_EXEC] {
            assert_eq!(refused(&mut client, op, "SELECT 1").await.0, "NotImplementedException");
        }
    });
}

const TIMEOUT: Duration = Duration::from_secs(10);

/// `main.items`, a row at a time.
struct RowByRow(i64);

#[async_trait]
impl Source for RowByRow {
    fn tables(&self) -> Vec<SourceTable> {
        vec![info("items", &items(), &["select"])]
    }

    async fn scan(
        &self,
        _: &str,
        _: &str,
        columns: &[String],
        _: &[Expr],
        _: Option<&Expr>,
    ) -> Result<ScannedRows, Error> {
        let wanted: Vec<usize> = columns.iter().map(|c| items().index_of(c).unwrap()).collect();
        let one = move |id| Ok(batch(&[row(id, "a", 1.0, "x")]).project(&wanted).unwrap());
        Ok(ScannedRows::Stream(futures::stream::iter((0..self.0).map(one)).boxed()))
    }
}

#[test]
fn query_whose_client_takes_no_rows_is_ended() {
    run_paused(async {
        let (events, mut told) = Events::new();
        let database = open_to_all(RowByRow(2 * DEFAULT_BATCH_CREDITS));
        let served = serving_by(Served::within(ServerMemory::default(), Some(TIMEOUT), events), [("db", database)]);
        let mut client = joined(&served, &["db"]).await;
        let sql = "SELECT id FROM items";

        ask(&mut client, (1, 1), OP_QUERY, sql);
        take_chunks(&mut client, DEFAULT_BATCH_CREDITS as usize).await;
        for _ in 0..DEFAULT_BATCH_CREDITS {
            tokio::time::sleep(TIMEOUT * 9 / 10).await;
            control(&mut client, 1, FT_CREDIT, vec![("n", 1.into())]);
            take_chunks(&mut client, 1).await;
        }
        let last = loop {
            let (header, _) = client.recv().await;
            if header.frame_type() != FT_RESP_CHUNK {
                break header;
            }
        };
        assert_eq!(last.frame_type(), FT_RESP_END, "{:?}", last.str("exception_message"));

        ask(&mut client, (1, 2), OP_QUERY, sql);
        take_chunks(&mut client, DEFAULT_BATCH_CREDITS as usize).await;
        let (kind, message) = answer(&mut client, (1, 2)).await.map(drop).unwrap_err();
        assert_eq!(kind, "TransactionException");
        assert!(message.contains("took no rows for 10s"), "{message}");
        assert_memory_released(&served).await;

        let mut outcomes = Vec::new();
        while outcomes.len() < 2 {
            let event = told.recv().await.unwrap();
            outcomes.extend((event.kind == Kind::Statement).then_some(event.outcome));
        }
        assert_eq!(outcomes, [Outcome::Ok, Outcome::Idle]);
    });
}

/// At its COMMIT, takes all the memory there is.
struct TakesAll(Arc<ServerMemory>, Arc<Mutex<Vec<Reservation>>>);

impl Inserter for TakesAll {
    fn insert(&self, _: SchemaRef, _: Vec<RecordBatch>) -> Result<(), String> {
        let held = Reservation::new(Arc::new(ClientMemory::new(Arc::clone(&self.0))));
        held.grow(1 << 30);
        self.1.lock().unwrap().push(held);
        Ok(())
    }
}

#[async_trait]
impl Source for TakesAll {
    fn tables(&self) -> Vec<SourceTable> {
        vec![info("items", &items(), &["select", "insert"])]
    }

    async fn scan(&self, _: &str, _: &str, _: &[String], _: &[Expr], _: Option<&Expr>) -> Result<ScannedRows, Error> {
        Ok(Vec::new().into())
    }

    fn inserter(&self, _: &str, _: &str) -> Option<Arc<dyn Inserter>> {
        Some(Arc::new(Self(Arc::clone(&self.0), Arc::clone(&self.1))))
    }
}

#[test]
fn write_whose_answer_is_not_sent_is_said_to_be_saved() {
    run(async {
        let shared = Arc::new(ServerMemory::new(1 << 30, 1 << 30));
        let memory = ServerMemory::new(1 << 30, 1 << 30).sharing(Arc::clone(&shared));
        let served = serving_within(memory, [("db", open_to_all(TakesAll(shared, Arc::default())))]);
        let mut client = joined(&served, &["db"]).await;
        let (_, message) = refused(&mut client, OP_QUERY, "INSERT INTO items VALUES (1, 'a', 1.0, 'x')").await;
        assert!(message.contains("is saved") && message.contains("all servers"), "{message}");
    });
}

/// `main.items`, whose rows never come.
struct NeverComes;

#[async_trait]
impl Source for NeverComes {
    fn tables(&self) -> Vec<SourceTable> {
        vec![info("items", &items(), &["select"])]
    }

    async fn scan(&self, _: &str, _: &str, _: &[String], _: &[Expr], _: Option<&Expr>) -> Result<ScannedRows, Error> {
        std::future::pending().await
    }
}

#[test]
fn query_that_takes_too_long_is_stopped() {
    run_paused(async {
        let served = Served::default().with_query_time(Some(TIMEOUT));
        let database = open_to_all(RowByRow(2 * DEFAULT_BATCH_CREDITS));
        let served = serving_by(served, [("db", database), ("never", open_to_all(NeverComes))]);
        let mut client = joined(&served, &["db", "never"]).await;
        let (kind, message) = refused(&mut client, OP_QUERY, "SELECT id FROM never.main.items").await;
        assert!(kind == "IOException" && message.contains("longer than the 10s"), "{kind}: {message}");
        // One whose client is slow is not.
        ask(&mut client, (1, 1), OP_QUERY, "SELECT id FROM items");
        tokio::time::sleep(TIMEOUT * 3).await;
        answer(&mut client, (1, 1)).await.unwrap();
        assert_memory_released(&served).await;
    });
}

/// A client that may run one at a time, and waits for none.
async fn one_at_a_time() -> Client {
    let parallel = Parallel { of_client: Some(NonZeroUsize::MIN), queue_time: Duration::ZERO, ..Parallel::default() };
    let served = Served::default().with_parallel(parallel);
    let served = serving_by(served, [("db", holding(&three())), ("never", open_to_all(NeverComes))]);
    joined(&served, &["db", "never"]).await
}

#[test]
fn sql_lets_go_of_its_place_before_its_client_is_told() {
    run(async {
        let mut client = one_at_a_time().await;
        for _ in 0..50 {
            query(&mut client, "SELECT id FROM items").await;
            query(&mut client, "INSERT INTO items VALUES (4, 'd', 1.0, 'x')").await;
            query(&mut client, "DELETE FROM items WHERE id = 4").await;
            let (_, message) = refused(&mut client, OP_QUERY, "SELECT 1 // 0 FROM items").await;
            assert!(!message.contains("at once"), "{message}");
        }
    });
}

#[test]
fn sql_takes_a_place() {
    run_paused(async {
        let mut client = one_at_a_time().await;
        ask(&mut client, (1, 2), OP_QUERY, "SELECT id FROM never.main.items");
        let (begun, _) = client.recv().await;
        assert_eq!((begun.frame_type(), begun.int("id")), (FT_RESP_SCHEMA, Some(2)));
        let (kind, message) = refused(&mut client, OP_QUERY, "SELECT id FROM items").await;
        assert!(kind == "IOException" && message.contains("one connection may run 1"), "{kind}: {message}");
    });
}
