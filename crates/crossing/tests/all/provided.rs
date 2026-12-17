//! One provider, served by several servers, and by servers of what those serve.

use std::sync::Arc;

use n6k_fusion_core::context::Context;
use n6k_fusion_core::database::Database;
use n6k_fusion_core::grants::GrantSpec;
use n6k_fusion_core::memory::ServerMemory;
use n6k_fusion_crossing::event::Events;
use n6k_fusion_crossing::provided::Provided;
use n6k_fusion_crossing::served::{Served, ServedDatabase, State};
use n6k_fusion_testing::memory::{Memory, row};

fn server() -> Arc<Served> {
    Arc::new(Served::within(ServerMemory::default(), None, Events::default()))
}

fn database() -> Arc<dyn Database> {
    Arc::new(Memory::new(&[row(1, "a", 1.0, "x")]))
}

fn select(filter: Option<&str>) -> Vec<GrantSpec> {
    vec![GrantSpec::everything("select", filter)]
}

fn add_entry(server: &Arc<Served>, name: &str) -> Arc<ServedDatabase> {
    server.add(name, Vec::new()).unwrap()
}

/// What a client may read of `table`: its filter, or `None` if it is not there.
fn select_filter(server: &Served, name: &str, table: &str) -> Option<String> {
    let entry = server.get(name, &Context::default())?;
    let State::Open(database) = &entry.state else { return None };
    database.table("main", table)?;
    let grant = database.grant("main", table, "select");
    Some(grant.filter().map_or("all".to_owned(), ToString::to_string))
}

/// Served by `first` as `a`, under `inner`, and what that serves by `second` as `b`, under `outer`.
struct Chain {
    provided: Provided,
    first: Arc<Served>,
    second: Arc<Served>,
    again: Provided,
}

fn chain(inner: Option<&str>, outer: Option<&str>) -> Chain {
    let (first, second) = (server(), server());
    let provided = Provided::new(Vec::new(), true);
    let entry = add_entry(&first, "a");
    let again = provided.served_from(&entry);
    assert!(again.source().is_none());
    assert!(provided.serve(&first, "a", &entry, database(), Some(select(inner))).unwrap());
    let source = again.source().unwrap();
    assert!(again.serve(&second, "b", &add_entry(&second, "b"), source, Some(select(outer))).unwrap());
    Chain { provided, first, second, again }
}

#[test]
fn change_reaches_every_server() {
    let Chain { provided, first, second, again: _again } = chain(Some("id > 1"), Some("id < 9"));
    assert_eq!(select_filter(&first, "a", "items").unwrap(), "id > Int64(1)");
    assert_eq!(select_filter(&second, "b", "items").unwrap(), "id > Int64(1) AND id < Int64(9)");
    let current = provided.database().unwrap();
    provided.set_grants(vec![GrantSpec::new("main", "items", "select", Some("id = 5"))], Some(&current)).unwrap();
    assert!(select_filter(&second, "b", "items").unwrap().contains("id = Int64(5)"));
    assert_eq!(select_filter(&first, "a", "hidden"), None);
    assert_eq!(select_filter(&second, "b", "hidden"), None);
    provided.set_grants_of(&first, "a", select(None)).unwrap();
    assert_eq!(select_filter(&second, "b", "items").unwrap(), "id = Int64(5) AND id < Int64(9)");
}

/// The view fits the provider and the first server, but not the grants of the second.
#[test]
fn change_that_does_not_fit_one_server_changes_none() {
    let Chain { provided, first, second, again: _again } = chain(None, Some("id < 9"));
    let current = provided.database().unwrap();
    let view = |sql: &str| ("main".to_owned(), "v".to_owned(), sql.to_owned());
    let add =
        |sql| provided.add_view(view(sql), Some(vec![GrantSpec::new("main", "v", "select", None)]), Some(&current));
    let error = add("SELECT name FROM items").unwrap_err();
    assert!(error.starts_with("b: main.v"), "{error}");
    assert_eq!((select_filter(&first, "a", "v"), select_filter(&second, "b", "v")), (None, None));
    add("SELECT id FROM items").unwrap();
    assert_eq!(select_filter(&first, "a", "v").unwrap(), "all");
    assert_eq!(select_filter(&second, "b", "v").unwrap(), "id < Int64(9)");
    assert!(add("SELECT id FROM items").unwrap_err().contains("already a view"));
}

#[test]
fn failure_reaches_every_server_until_it_is_replaced() {
    let Chain { provided, first, second, again } = chain(None, None);
    let current = provided.database().unwrap();
    provided.fail("no luck".to_owned());
    for (server, name) in [(&first, "a"), (&second, "b")] {
        let entry = server.entry(name).unwrap();
        assert!(matches!(&entry.state, State::Failed(why) if *why == format!("{name}: no luck")));
    }
    assert_eq!(again.failure().unwrap(), "no luck");
    provided.replace(&current).unwrap();
    assert_eq!((again.failure(), select_filter(&second, "b", "items").unwrap()), (None, "all".to_owned()));
}

#[test]
fn removal_takes_what_serves_it_again() {
    let Chain { provided, first, second, again } = chain(None, None);
    let removed = provided.remove(&first, "a").unwrap();
    assert_eq!(removed, [(second.id, "b".to_owned()), (first.id, "a".to_owned())]);
    assert!(first.entry("a").is_none() && second.entry("b").is_none());
    assert!(provided.database().is_none() && again.source().is_none());
    assert!(provided.remove(&first, "a").unwrap_err().to_string().contains('a'));
}

#[test]
fn one_removed_before_it_is_open_is_not_served() {
    let (server, provided) = (server(), Provided::new(Vec::new(), true));
    let entry = add_entry(&server, "a");
    provided.remove(&server, "a").unwrap();
    let later = add_entry(&server, "a");
    assert!(!provided.serve(&server, "a", &entry, database(), None).unwrap());
    assert!(provided.database().is_none());
    assert!(provided.serve(&server, "a", &later, database(), None).unwrap());
}

#[test]
fn server_that_is_gone_is_let_go_of() {
    let Chain { provided, first, second, again } = chain(None, None);
    drop(second);
    assert!(again.database().is_none());
    provided.replace(&database()).unwrap();
    assert_eq!(select_filter(&first, "a", "items").unwrap(), "all");
    drop(first);
    assert!(provided.database().is_none());
}
