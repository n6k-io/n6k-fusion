//! Several databases on one socket: a statement may name those that are open, and no other.

use std::sync::Arc;

use n6k_fusion_core::grants::{Governed, GrantSpec};
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{Memory, Row, batch, row};
use n6k_fusion_testing::plans::{self, captured};
use n6k_fusion_testing::{run, serving};

fn held() -> Vec<Row> {
    vec![row(2, "b", 2.0, "y"), row(4, "d", 10.0, "y")]
}

/// `db` and `other` are open, `read_only` is served, and `nope` is not there.
async fn client() -> (Client, Arc<Memory>, Arc<Memory>) {
    let [own, other, inner] = [(); 3].map(|()| Arc::new(Memory::new(&held())));
    let select = |table: &str| GrantSpec {
        schema: "main".to_owned(),
        table: table.to_owned(),
        verb: "select".to_owned(),
        filter: None,
    };
    let read_only = Governed::new(inner, vec![select("items")]).unwrap();
    let served = serving([("db", own.clone()), ("other", other.clone()), ("read_only", Arc::new(read_only))]);
    (Client::new(&served, &["db", "other"]).await, own, other)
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
            let (mut client, own, other) = client().await;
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
fn catalogs_not_open_are_refused() {
    run(async {
        let (mut client, own, other) = client().await;
        for catalog in ["read_only", "nope"] {
            let mut errors = vec![client.alone(1, &plans::all_of(&[catalog, "main", "items"])).await.unwrap_err()];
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
        let (mut client, _, _) = client().await;
        client.open(3, "read_only").await;
        client.alone(1, &plans::all_of(&["read_only", "main", "items"])).await.unwrap();
        for verb in VERBS {
            let error = write(&mut client, verb, "read_only").await.unwrap_err();
            assert!(error.contains("does not take"), "{error}");
        }
    });
}
