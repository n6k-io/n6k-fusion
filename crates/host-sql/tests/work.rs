//! What is settled of a statement before it runs, whoever made its plan.

use n6k_fusion_common::types::{Column, Columns, Type};
use n6k_fusion_common::wire::plan::{Work, parse};
use n6k_fusion_core::Core;
use n6k_fusion_host_sql::Planner;
use n6k_fusion_serving::event::Facts;
use n6k_fusion_serving::sql::{Sql, SqlDialect};
use n6k_fusion_serving::work::{change, prepare};
use n6k_fusion_testing::memory::{holding, row};
use n6k_fusion_testing::run;

fn core() -> Core {
    Core::new(vec![("db".to_owned(), holding(&[row(1, "a", 1.0, "x")]))])
}

/// A client's, whose tables have no database but in `scan`.
fn captured(name: &str) -> Work {
    let path = format!("{}/../../tests/fixtures/plans/{name}.json", env!("CARGO_MANIFEST_DIR"));
    parse(&std::fs::read_to_string(path).unwrap()).unwrap().remove(0).work
}

fn told(facts: &Facts) -> (Option<&'static str>, Vec<String>) {
    (facts.verb.get().copied(), facts.tables.get().cloned().unwrap_or_default())
}

#[test]
fn sql_tells_its_verb_and_its_tables() {
    run(async {
        for (sql, verb, tables) in [
            ("SELECT a.id FROM items a, items b", "select", vec!["db.main.items"]),
            ("INSERT INTO items VALUES (2, 'b', 2.0, 'y')", "insert", vec!["db.main.items"]),
            ("INSERT INTO items SELECT * FROM items", "insert", vec!["db.main.items"]),
            ("INSERT INTO items DEFAULT VALUES", "insert", vec!["db.main.items"]),
            ("UPDATE items SET price = 2 WHERE id = 1", "update", vec!["db.main.items"]),
            ("DELETE FROM items", "delete", vec!["db.main.items"]),
            ("SELECT table_name FROM information_schema.tables", "select", vec![]),
            ("SELECT 1", "select", vec![]),
        ] {
            let (core, facts) = (core(), Facts::default());
            let planned = Planner.plan(sql, SqlDialect::DuckDb, &core, &[], Some("db")).await;
            let mut planned = planned.map_err(|e| e.message).unwrap();
            let lent: Vec<_> = planned.lent.iter().collect();
            prepare([&mut planned.work], &lent, &core, Some("db"), &[], &facts).map_err(|e| e.message).unwrap();
            assert_eq!(told(&facts), (Some(verb), tables.into_iter().map(str::to_owned).collect()), "{sql}");
        }
    });
}

#[test]
fn a_clients_tables_are_of_the_database_it_is_on() {
    let facts = Facts::default();
    let mut work = captured("update");
    prepare([&mut work], &[], &core(), Some("db"), &[], &facts).map_err(|e| e.message).unwrap();
    assert_eq!(told(&facts), (Some("update"), vec!["db.main.items".to_owned()]));
    let Work::Write(written) = work else { panic!("a read") };
    assert_eq!(written.write.catalog.as_deref(), Some("db"));
}

#[test]
fn tables_of_no_database_are_refused() {
    let mut read = captured("scan");
    if let Work::Read(plan) = &mut read {
        n6k_fusion_protocol::plan::walk(plan, |read| {
            let names = n6k_fusion_protocol::plan::names(read);
            names.drain(..names.len() - 2);
        })
        .unwrap();
    }
    for mut work in [read, captured("update")] {
        let error = prepare([&mut work], &[], &core(), None, &[], &Facts::default()).unwrap_err();
        assert!(error.message.contains("which database main.items is of"), "{}", error.message);
    }
}

#[test]
fn a_database_that_is_gone_says_why() {
    let facts = Facts::default();
    let gone = [("db".to_owned(), "db is away".to_owned())];
    let error = prepare([&mut captured("update")], &[], &Core::new(vec![]), Some("db"), &gone, &facts).unwrap_err();
    assert_eq!(error.message, "db is away");
    assert_eq!(told(&facts), (Some("update"), vec!["db.main.items".to_owned()]));
}

#[test]
fn rows_that_are_sent_are_no_table() {
    let (core, facts) = (core(), Facts::default());
    let lent = core.lend(Columns::new(vec![Column::new("c0", Type::Text, true)]));
    let mut work = captured("scan");
    let Work::Read(plan) = &mut work else { panic!("a write") };
    n6k_fusion_protocol::plan::walk(plan, |read| {
        *n6k_fusion_protocol::plan::names(read) =
            vec![lent.table().catalog.unwrap(), lent.table().schema, lent.table().name];
    })
    .unwrap();
    prepare([&mut work], &[&lent], &core, Some("db"), &[], &facts).map_err(|e| e.message).unwrap();
    assert_eq!(told(&facts), (Some("select"), vec![]));
}

#[test]
fn rows_no_one_sends_are_refused() {
    let Work::Write(written) = captured("insert") else { panic!("a read") };
    assert!(change(*written, None, false, false).is_err());
}
