//! Changes the client reads the grants of, and would not send.

use std::sync::Arc;

use n6k_fusion_core::grants::{Governed, GrantSpec};
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Row, row};
use n6k_fusion_testing::plans::{self, captured};
use n6k_fusion_testing::{run, serving};
use serde_json::json;

use crate::upstream::InPostgres;

fn held() -> Vec<Row> {
    vec![row(2, "b", 2.0, "x"), row(4, "d", 10.0, "y")]
}

#[test]
fn change_that_ends_its_transaction_commits() {
    run(async {
        let postgres = InPostgres::make(&held()).await;
        let mut client = Client::new(&serving([("pg", postgres.database())]), &["pg"]).await;
        client.alone(1, &captured("update", &[])).await.unwrap();
        assert_eq!(postgres.stored().await, [row(2, "b", 3.0, "x"), held()[1].clone()]);
        client.alone(1, &captured("delete", &[])).await.unwrap();
        assert_eq!(postgres.stored().await, [row(2, "b", 3.0, "x")]);
    });
}

/// A change tells which rows it names, so it needs `select` too.
#[test]
fn change_without_select_is_refused() {
    run(async {
        let postgres = InPostgres::make(&held()).await;
        let grants = ["update", "delete"].map(|verb| GrantSpec {
            schema: "main".to_owned(),
            table: "items".to_owned(),
            verb: verb.to_owned(),
            filter: None,
        });
        let governed = Governed::new(postgres.database(), grants.into()).unwrap();
        let mut client = Client::new(&serving([("pg", Arc::new(governed))]), &["pg"]).await;
        for verb in ["update", "delete"] {
            let error = client.alone(1, &captured(verb, &[])).await.unwrap_err();
            assert!(error.contains("does not take"), "{error}");
        }
        assert_eq!(postgres.stored().await, held());
    });
}

#[test]
fn condition_cannot_read_a_table() {
    run(async {
        let postgres = InPostgres::make(&held()).await;
        let mut client = Client::new(&serving([("pg", postgres.database())]), &["pg"]).await;
        for table in ["hidden", "items"] {
            let tuples = plans::table(&["pg", "main", table]);
            let exists = json!({ "subquery": { "setPredicate": { "predicateOp": "PREDICATE_OP_EXISTS", "tuples": tuples } } });
            client.alone(1, &captured("delete", &[("condition", exists)])).await.unwrap_err();
        }
        assert_eq!(postgres.stored().await, held());
    });
}
