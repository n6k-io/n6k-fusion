//! Several databases on one socket: a statement may name those that are open, and no other.

use futures::FutureExt;
use std::sync::Arc;

use n6k_fusion_protocol::provider::{GrantSpec, Provider};
use n6k_fusion_scan::Scanned;
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{Memory, Row, batch, everything, holding, row, rows};
use n6k_fusion_testing::plans::{self, captured};
use n6k_fusion_testing::{run, serving};
use serde_json::json;

/// `db` and `other` are open, `closed` is served, and `nope` is not there.
async fn client() -> Client {
    let [db, other, closed] = [1, 2, 3].map(|id| holding(&[row(id, "n", 1.0, "x")]));
    Client::new(&serving([("db", db), ("other", other), ("closed", closed)]), &["db", "other"]).await
}

#[test]
fn reads_reach_the_catalog_they_name() {
    run(async {
        let mut client = client().await;
        for (ns, names, id) in [
            (1, &["main", "items"][..], 1),
            (2, &["main", "items"], 2),
            (1, &["db", "main", "items"], 1),
            (1, &["other", "main", "items"], 2),
        ] {
            let found = rows(&client.alone(ns, &plans::all_of(names)).await.unwrap());
            assert_eq!(found, [row(id, "n", 1.0, "x")], "{names:?} on {ns}");
        }
    });
}

#[test]
fn catalogs_not_open_are_refused() {
    run(async {
        let mut client = client().await;
        for catalog in ["closed", "nope"] {
            let error = client.alone(1, &plans::all_of(&[catalog, "main", "items"])).await.unwrap_err();
            assert!(error.contains("n6k-fusion refuses") && error.contains(catalog), "{error}");
        }
        client.open(3, "closed").await;
        client.alone(1, &plans::all_of(&["closed", "main", "items"])).await.unwrap();
    });
}

#[test]
fn a_transaction_reads_one_that_is_opened_within_it() {
    run(async {
        let mut client = client().await;
        let link = client.link(1, None);
        client.run(link, &plans::all_of(&["db", "main", "items"])).await.unwrap();
        client.open(3, "closed").await;
        client.run(link, &plans::all_of(&["closed", "main", "items"])).await.unwrap();
        client.end(link, "COMMIT").await.unwrap();
    });
}

#[test]
fn a_query_of_two_is_served() {
    run(async {
        let [left, right] = ["db", "other"].map(|catalog| plans::table(&[catalog, "main", "items"]));
        let plan = plans::query(json!({ "cross": { "left": left, "right": right } }), 2 * plans::WIDTH);
        let found = client().await.alone(1, &plan).await.unwrap();
        let ids: Vec<(i64, i64)> = found
            .iter()
            .flat_map(|batch| {
                use arrow::array::AsArray;
                use arrow::datatypes::Int64Type;
                let of = |at: usize| batch.column(at).as_primitive::<Int64Type>().values().to_vec();
                of(0).into_iter().zip(of(plans::WIDTH)).collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(ids, [(1, 2)]);
    });
}

/// `db` and `other` are open, and `read_only` is served.
async fn writer() -> (Client, Arc<Memory>, Arc<Memory>) {
    let [own, other, inner] = [(); 3].map(|()| Arc::new(Memory::new(&held())));
    let of = |memory: &Arc<Memory>, grants: Vec<GrantSpec>| {
        let provider = Scanned::new(Arc::clone(memory) as _);
        assert_eq!(provider.set_grants(grants).now_or_never().unwrap().unwrap(), []);
        Arc::new(provider) as _
    };
    let read_only = of(&inner, vec![GrantSpec::new("main", "items", "select", None)]);
    let served = [("db", of(&own, everything())), ("other", of(&other, everything())), ("read_only", read_only)];
    (Client::new(&serving(served), &["db", "other"]).await, own, other)
}

fn held() -> Vec<Row> {
    vec![row(2, "b", 2.0, "y"), row(4, "d", 10.0, "y")]
}

async fn write(client: &mut Client, verb: &str, catalog: &str) -> Result<(), String> {
    let link = client.link(1, None);
    match verb {
        "insert" => client.insert(link, catalog, &batch(&[row(9, "n", 1.5, "x")])).await?,
        _ => drop(client.run(link, &captured(verb, &[("catalog", catalog.into())])).await?),
    }
    client.end(link, "COMMIT").await
}

const VERBS: [&str; 3] = ["insert", "update", "delete"];

#[test]
fn writes_reach_the_catalog_they_name() {
    run(async {
        for (catalog, reaches_own) in [("other", false), ("db", true), ("", true)] {
            let (mut client, own, other) = writer().await;
            for verb in VERBS {
                write(&mut client, verb, catalog).await.unwrap();
            }
            let (reached, spared) = if reaches_own { (own, other) } else { (other, own) };
            assert_eq!(reached.stored(), [row(2, "b", 3.0, "y"), row(9, "n", 1.5, "x")], "{catalog:?}");
            assert_eq!(spared.stored(), held(), "{catalog:?}");
        }
    });
}

#[test]
fn writes_to_catalogs_not_open_are_refused() {
    run(async {
        let (mut client, own, other) = writer().await;
        for catalog in ["read_only", "nope"] {
            let mut errors = Vec::new();
            for verb in VERBS {
                errors.push(write(&mut client, verb, catalog).await.unwrap_err());
            }
            for error in errors {
                assert!(error.contains("n6k-fusion refuses") && error.contains(catalog), "{error}");
            }
        }
        assert_eq!((own.stored(), other.stored()), (held(), held()));
    });
}

#[test]
fn grants_of_the_named_catalog_apply() {
    run(async {
        let (mut client, _, _) = writer().await;
        client.open(3, "read_only").await;
        client.alone(1, &plans::all_of(&["read_only", "main", "items"])).await.unwrap();
        for verb in VERBS {
            let error = write(&mut client, verb, "read_only").await.unwrap_err();
            assert!(error.contains("does not take"), "{error}");
        }
    });
}

/// What is written to one is read from the other: as rows, since neither holds both.
#[test]
fn source_of_a_write_may_be_of_another_catalog() {
    run(async {
        let (mut client, own, other) = writer().await;
        let from = |catalog: &str| {
            let plan = plans::fixture("update_from_same").to_string();
            serde_json::from_str(&plan.replace(r#"["db","main","more"]"#, &format!(r#"["{catalog}","main","items"]"#)))
        };
        let link = client.link(1, None);
        // `db` first, so that the two differ.
        client.run(link, &captured("update", &[])).await.unwrap();
        client.end(link, "COMMIT").await.unwrap();
        assert_eq!(own.stored(), [row(2, "b", 3.0, "y"), row(4, "d", 10.0, "y")]);
        let link = client.link(1, None);
        client.run(link, &from("other").unwrap()).await.unwrap();
        client.end(link, "COMMIT").await.unwrap();
        assert_eq!((own.stored(), other.stored()), (held(), held()));
    });
}
