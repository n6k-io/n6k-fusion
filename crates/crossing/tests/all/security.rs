//! What a plan's relations may reach, and the requests that are never served.

use n6k_fusion_crossing::frame::*;
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{holding, row, rows};
use n6k_fusion_testing::{plans, run, serving};
use serde_json::{Value as Json, json};

async fn client() -> Client {
    Client::new(&serving([("db", holding(&[row(1, "a", 1.5, "x")]))]), &["db"]).await
}

async fn refused(plan: &Json) {
    let error = client().await.alone(1, plan).await.unwrap_err();
    assert!(error.contains("n6k-fusion refuses"), "{error}");
}

fn files() -> Json {
    plans::read(json!({ "localFiles": { "items": [{ "uriFile": "file:///etc/passwd", "parquet": {} }] } }))
}

#[test]
fn captured_scan_is_served() {
    run(async { assert_eq!(client().await.alone(1, &plans::fixture("scan")).await.unwrap()[0].num_rows(), 1) });
}

#[test]
fn local_files_are_refused() {
    run(refused(&plans::query(files(), 4)));
}

#[test]
fn local_files_inside_a_union_are_refused() {
    let inputs = [plans::table(&["db", "main", "items"]), files()];
    run(refused(&plans::query(json!({ "set": { "op": "SET_OP_UNION_ALL", "inputs": inputs } }), 4)));
}

#[test]
fn extension_table_is_refused() {
    let evil = json!({ "extensionTable": { "detail": { "@type": "type.googleapis.com/evil.Table" } } });
    run(refused(&plans::query(plans::read(evil), 4)));
}

#[test]
fn unknown_extension_is_refused() {
    let evil = json!({ "extensionSingle": {
        "input": plans::table(&["db", "main", "items"]), "detail": { "@type": "type.googleapis.com/evil.Wrapper" }
    } });
    run(refused(&plans::query(evil, 4)));
}

#[test]
fn unregistered_tables_are_refused() {
    let names: [&[&str]; 5] = [
        &["db", "main", "nope"],
        &["other", "main", "items"],
        &["db", "information_schema", "tables"],
        &["/etc/passwd"],
        &["db", "main", "/etc/passwd"],
    ];
    run(async {
        for names in names {
            refused(&plans::all_of(names)).await;
        }
    });
}

#[test]
fn sql_requests_are_refused() {
    run(async {
        let mut client = client().await;
        for op in [6, 7] {
            let request = vec![("t", FT_REQ.into()), ("id", 1.into()), ("op", op.into()), ("ns", 1.into())];
            client.send([request, vec![("sql", "SELECT 1".into())]].concat(), &[]);
            let (answer, _) = client.recv().await;
            assert_eq!((answer.frame_type(), answer.int("id"), answer.int("ns")), (FT_ERR, Some(1), Some(1)));
            assert_eq!(answer.str("exception_message"), Some(format!("op {op} is not served").as_str()));
        }
    });
}

#[test]
fn ddl_and_catalog_controls_are_refused() {
    run(async {
        let mut client = client().await;
        for control in ["DDL\nCREATE TABLE t (i INT)", "VIEW\nmain\nv\n{}", "TABLES\nmain"] {
            let link = client.link(1, None);
            client.control(link, control);
            let error = client.reply(link).await.unwrap_err();
            assert!(error.contains("n6k-fusion does not serve"), "{error}");
        }
    });
}

fn granted(input: Json, condition: Json) -> Json {
    let detail = json!({ "@type": "type.googleapis.com/crossing.Granted", "condition": condition });
    json!({ "extensionSingle": { "input": input, "detail": detail } })
}

/// `id + (i64::MAX - 5) > 0` overflows on the hidden row, and on no other.
#[test]
fn what_is_over_a_granted_read_never_runs_on_a_row_it_drops() {
    let held = [row(1, "a", 1.0, "y"), row(2, "b", 2.0, "y"), row(9, "HIDDEN", 9.0, "x")];
    run(async {
        let mut client = Client::new(&serving([("db", holding(&held))]), &["db"]).await;
        let mut functions = plans::Functions::captured();
        let is_y = functions.call("equal", "bool", &[plans::field(3), plans::literal("string", "y")]);
        let sum = functions.call("add", "i64", &[plans::field(0), plans::literal("i64", i64::MAX - 5)]);
        let positive = functions.call("gt", "bool", &[sum, plans::literal("i64", 0)]);
        let read = granted(plans::table(&["db", "main", "items"]), is_y);
        let plan = functions.declared_in(plans::query(plans::filter(read, positive), plans::WIDTH));
        let answer = client.alone(1, &plan).await.unwrap();
        let ids: Vec<i64> = rows(&answer).iter().map(|r| r.0).collect();
        assert_eq!(ids, [1, 2]);
    });
}

#[test]
fn granted_over_what_is_not_a_read_is_refused() {
    run(async {
        let mut functions = plans::Functions::captured();
        let is_y = functions.call("equal", "bool", &[plans::field(3), plans::literal("string", "y")]);
        let filtered = plans::filter(plans::table(&["db", "main", "items"]), is_y.clone());
        let plan = functions.declared_in(plans::query(granted(filtered, is_y), plans::WIDTH));
        let error = client().await.alone(1, &plan).await.unwrap_err();
        assert!(error.contains("a Granted over what is not a read"), "{error}");
    });
}

/// Wherever a plan names it: here, in a subquery of a condition.
#[test]
fn unregistered_table_of_a_subquery_is_refused() {
    let within = |names: &[&str]| {
        json!({ "subquery": { "setPredicate": {
        "predicateOp": "PREDICATE_OP_EXISTS", "tuples": plans::table(names)
    } } })
    };
    run(async {
        let items = plans::table(&["db", "main", "items"]);
        for names in [&["other", "main", "items"], &["db", "main", "nope"]] {
            refused(&plans::query(plans::filter(items.clone(), within(names)), 4)).await;
        }
        let own = plans::query(plans::filter(items.clone(), within(&["main", "items"])), 4);
        assert_eq!(client().await.alone(1, &own).await.unwrap()[0].num_rows(), 1);
    });
}
