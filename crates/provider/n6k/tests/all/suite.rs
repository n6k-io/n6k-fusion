//! The provider suite on a remote whose own grants are those asked, but for what reads the connection's context; and what
//! is granted here.

use std::sync::Arc;

use n6k_fusion_protocol::provider::{Change, ErrorKind, GrantSpec, Provider, Source};
use n6k_fusion_scan::Scanned;
use n6k_fusion_testing::memory::{Memory, Row, everything, granted, row};
use n6k_fusion_testing::plans::{Functions, WIDTH, field, literal, table};
use n6k_fusion_testing::suite::{Makes, plan, read};
use n6k_fusion_testing::{provider_suite, run, serving};
use serde_json::json;

use crate::remote::{open_to_all, opened};

struct OfRemote;

impl Makes for OfRemote {
    const ITEMS: &[&str] = &["main", "items"];

    async fn make(rows: &[Row], grants: Vec<GrantSpec>) -> Arc<dyn Provider> {
        open_to_all(serving([("remote", granted(Memory::new(rows), grants))]), "remote").await
    }
}

provider_suite!(OfRemote:
    nothing_is_there_until_it_is_granted, reads_what_is_granted, a_transaction_reads_again,
    errors_do_not_tell_of_hidden_rows, answers_each_item_it_is_asked, committed_write_is_saved,
    rolled_back_write_is_not_saved, write_not_granted_is_refused, write_reaches_only_granted_rows,
    a_source_of_its_own_is_read_by_it,
);

/// The remote shows both tables, whatever is granted here.
#[test]
fn a_table_not_granted_here_is_not_read() {
    run(async {
        let everything = vec![GrantSpec::everything("select", None)];
        let served = serving([("remote", granted(Memory::new(&[row(1, "a", 1.0, "x")]), everything))]);
        let provider = opened(served, "remote").await;
        let of = |name: &str| plan(table(&["main", name]), WIDTH, &Functions::default());
        assert!(provider.tables().is_empty());
        assert_eq!(read(&*provider, of("items")).await.unwrap_err().kind, ErrorKind::Permission);

        assert_eq!(provider.set_grants(vec![GrantSpec::new("main", "items", "select", None)]).await.unwrap(), []);
        assert_eq!(read(&*provider, of("items")).await.unwrap().len(), 1);
        assert_eq!(read(&*provider, of("hidden")).await.unwrap_err().kind, ErrorKind::Permission);

        let filtered = GrantSpec::new("main", "items", "select", Some("cat = 'x'"));
        let problems = provider.set_grants(vec![GrantSpec::everything("select", None), filtered]).await.unwrap();
        assert!(problems.len() == 1 && problems[0].0 == "main.items", "{problems:?}");
        let error = read(&*provider, of("items")).await.unwrap_err();
        assert!(error.message.contains("\"main.items\" cannot be served"), "{error}");
        assert_eq!(read(&*provider, of("hidden")).await.unwrap().len(), 1);
    });
}

/// It keeps the grants that still fit.
#[test]
fn opened_again_it_has_its_grants() {
    run(async {
        let served = serving([("remote", granted(Memory::new(&[row(1, "a", 1.0, "x")]), everything()))]);
        let provider = opened(Arc::clone(&served), "remote").await;
        let of = |name: &str| GrantSpec::new("main", name, "select", None);
        assert_eq!(provider.set_grants(vec![of("items"), of("hidden")]).await.unwrap(), []);
        served.replace("remote", granted(Memory::new(&[]), vec![of("items")])).unwrap();
        let (now, problems) = provider.reopened().await.unwrap().unwrap();
        assert_eq!(problems, [("main.hidden".to_owned(), "no such table to grant".to_owned())]);
        let mut names: Vec<String> = now.tables().into_iter().map(|table| table.name).collect();
        names.sort();
        // What clients knew of one that is gone, they still do.
        assert_eq!(names, ["hidden", "items"]);
        let read_of = |name: &str| plan(table(&["main", name]), WIDTH, &Functions::default());
        assert_eq!(read(&*now, read_of("items")).await.unwrap(), []);
        assert!(read(&*now, read_of("hidden")).await.unwrap_err().message.contains("no longer exists"));
    });
}

/// The remote would let it: what is granted here is all there is to stop it.
#[test]
fn source_of_a_write_is_not_read_of_a_table_not_granted_here() {
    run(async {
        let memory = Arc::new(Memory::new(&[row(1, "a", 1.0, "x")]));
        let remote = Scanned::new(Arc::clone(&memory) as _);
        remote.set_grants(everything()).await.unwrap();
        let provider = opened(serving([("remote", Arc::new(remote) as _)]), "remote").await;
        let on_items = |verb: &str| GrantSpec::new("main", "items", verb, None);
        assert_eq!(provider.set_grants(vec![on_items("select"), on_items("insert")]).await.unwrap(), []);
        let columns = json!(["id", "name", "price", "cat"]);
        let write = json!({
            "verb": 1, "table": "items", "targetColumns": columns, "setColumns": columns, "sourceWidth": WIDTH
        });
        for (from, is_read) in [("items", true), ("hidden", false)] {
            let source = serde_json::from_value(table(&["main", from])).unwrap();
            let mut transaction = provider.begin(false).await.unwrap();
            let written = transaction
                .write(Change {
                    write: serde_json::from_value(write.clone()).unwrap(),
                    declared: Vec::new(),
                    source: Some(Source::Plan(Box::new(source))),
                    continues: false,
                    more: false,
                })
                .await;
            assert_eq!(
                written.map(drop).map_err(|error| error.kind).err(),
                (!is_read).then_some(ErrorKind::Permission)
            );
            transaction.rollback().await;
        }
    });
}

/// A table that has row ids, whose grant here filters its rows: as a `Granted` the remote applies, and here.
#[test]
fn rows_a_grant_here_hides_are_not_read() {
    run(async {
        let held = [row(1, "a", 1.0, "x"), row(2, "b", 1.0, "y")];
        for filter in ["cat = 'x'", "id / 2 = 0"] {
            let remote = serving([("remote", granted(Memory::new(&held), everything()))]);
            let provider = open_to_all(remote, "remote").await;
            let catalog = n6k_fusion_provider_narrowed::Narrowed::new(provider as _);
            let grants = vec![GrantSpec::new("main", "items", "select", Some(filter))];
            assert_eq!(catalog.set_grants(grants).await.unwrap(), []);
            let found = read(&catalog, plan(table(&["main", "items"]), WIDTH, &Functions::default())).await;
            assert_eq!(found.unwrap_or_else(|e| panic!("{filter}: {e}")), [held[0].clone()], "{filter}");
        }
    });
}

/// `INSERT INTO items SELECT * FROM items`, whose rows are read here under its grant, in the transaction that writes.
#[test]
fn rows_a_grant_here_shows_are_the_source_of_a_write_there() {
    run(async {
        let held = [row(1, "a", 1.0, "x"), row(2, "b", 1.0, "y")];
        let remote = serving([("remote", granted(Memory::new(&held), everything()))]);
        let provider = open_to_all(remote, "remote").await;
        let catalog = n6k_fusion_provider_narrowed::Narrowed::new(provider as _);
        let grants = ["select", "insert"]
            .map(|verb| GrantSpec::new("main", "items", verb, (verb == "select").then_some("id / 2 = 0")));
        assert_eq!(catalog.set_grants(grants.into()).await.unwrap(), []);
        let write = serde_json::from_value(json!({
            "schema": "main", "table": "items", "verb": 1, "setColumns": ["id", "name", "price", "cat"], "sourceWidth": 4
        }))
        .unwrap();
        let source = serde_json::from_value(table(&["main", "items"])).unwrap();
        let change = Change {
            write,
            declared: Vec::new(),
            source: Some(Source::Plan(Box::new(source))),
            continues: false,
            more: false,
        };
        let mut transaction = catalog.begin(false).await.unwrap();
        let written = tokio::time::timeout(std::time::Duration::from_secs(5), transaction.write(change)).await;
        assert!(matches!(
            written.expect("it does not wait on itself"),
            Ok(n6k_fusion_protocol::provider::Written::Count(1))
        ));
        transaction.commit().await.unwrap();
    });
}

/// `UPDATE items SET price = 9 FROM hidden h WHERE items.id = h.id`, of `hidden` as its grant here shows it.
#[test]
fn update_from_rows_a_grant_here_shows() {
    run(async {
        let held = [row(1, "a", 1.0, "x"), row(2, "b", 1.0, "y")];
        let remote = serving([("remote", granted(Memory::new(&held), everything()))]);
        let provider = open_to_all(remote, "remote").await;
        let catalog = n6k_fusion_provider_narrowed::Narrowed::new(provider as _);
        let mut grants: Vec<GrantSpec> =
            ["select", "update"].map(|verb| GrantSpec::new("main", "items", verb, None)).into();
        grants.push(GrantSpec::new("main", "hidden", "select", Some("id / 2 = 0")));
        assert_eq!(catalog.set_grants(grants).await.unwrap(), []);
        let mut functions = Functions::default();
        let same = functions.call("equal", "bool", &[field(0), field(WIDTH)]);
        let write = serde_json::from_value(json!({
            "schema": "main", "table": "items", "verb": 2, "sourceWidth": WIDTH, "condition": same,
            "setColumns": ["price"], "values": [literal("fp64", 9.0)], "targetColumns": ["id", "name", "price", "cat"]
        }))
        .unwrap();
        let source = serde_json::from_value(table(&["main", "hidden"])).unwrap();
        let declared = plan(table(&["main", "items"]), WIDTH, &functions).extensions;
        let change =
            Change { write, declared, source: Some(Source::Plan(Box::new(source))), continues: false, more: false };
        let mut transaction = catalog.begin(false).await.unwrap();
        let written = tokio::time::timeout(std::time::Duration::from_secs(5), transaction.write(change)).await;
        let written = written.expect("it does not wait on itself");
        assert!(matches!(written, Ok(n6k_fusion_protocol::provider::Written::Count(1))), "{:?}", written.err());
        transaction.commit().await.unwrap();
    });
}
