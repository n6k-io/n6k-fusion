//! What a plan's relations may reach, and the requests that are never served.

use std::sync::Arc;

use n6k_fusion_crossing::frame::*;
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{Memory, row};
use n6k_fusion_testing::{plans, run, serving};
use serde_json::{Value as Json, json};

async fn client() -> Client {
    Client::new(&serving([("db", Arc::new(Memory::new(&[row(1, "a", 1.5, "x")])))]), &["db"]).await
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
