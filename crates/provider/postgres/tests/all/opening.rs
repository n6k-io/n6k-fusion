//! Which of the upstream's tables are served, and how they are read again.

use n6k_fusion_common::net::BlockNetworks;
use n6k_fusion_protocol::provider::{self, GrantSpec, Provider as _};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::everything;
use n6k_fusion_testing::run;

use crate::upstream::{InPostgres, open, open_all, table, try_open, try_open_blocking};

fn names(database: &dyn provider::Provider) -> Vec<String> {
    database.tables().into_iter().map(|t| format!("{}.{}", t.schema, t.name)).collect()
}

#[test]
fn all_of_them_are_opened_where_none_are_named() {
    run(async {
        let postgres = InPostgres::make(&[]).await;
        let user = "n6k_fusion_reader";
        postgres
            .admin
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS side, closed CASCADE;
                 CREATE SCHEMA side; CREATE SCHEMA closed;
                 CREATE TABLE closed.t (id bigint);
                 CREATE VIEW side.seen AS SELECT id FROM main.items;
                 CREATE TABLE side.refused (id bigint);
                 CREATE TABLE side.empty ();
                 CREATE TABLE side.parted (id bigint NOT NULL, k int) PARTITION BY LIST (k);
                 CREATE TABLE side.parted_1 PARTITION OF side.parted FOR VALUES IN (1);
                 DO $$ BEGIN CREATE ROLE {user} LOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END $$;
                 GRANT USAGE ON SCHEMA main, side TO {user};
                 GRANT SELECT ON main.items, side.seen, side.empty, side.parted, side.parted_1, closed.t TO {user};"
            ))
            .await
            .unwrap();
        let reader = open_all(user).await;
        assert_eq!(names(&*reader), ["main.items", "side.parted", "side.seen"]);
        let items = table(&*reader, "main", "items");
        assert_eq!((items.primary_keys, items.row_ids), (vec!["id".to_owned()], true));
        assert!(!table(&*reader, "side", "parted").row_ids);

        postgres
            .admin
            .batch_execute(&format!("GRANT SELECT ON side.refused TO {user}; DROP VIEW side.seen"))
            .await
            .unwrap();
        let (again, problems) = reader.reopened().await.unwrap().unwrap();
        assert_eq!(names(&*again), ["main.items", "side.parted", "side.refused"]);
        assert_eq!(problems, []);
        let gone = "DROP SCHEMA side, closed CASCADE; DROP OWNED BY";
        postgres.admin.batch_execute(&format!("{gone} {user}; DROP ROLE {user}")).await.unwrap();
    });
}

#[test]
fn what_the_user_has_no_privilege_for() {
    run(async {
        let postgres = InPostgres::make(&[]).await;
        let user = "n6k_fusion_limited";
        let role = format!(
            "DO $$ BEGIN CREATE ROLE {user} LOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END $$;
             DROP OWNED BY {user}"
        );
        postgres.admin.batch_execute(&role).await.unwrap();
        let error = try_open(user, None).await.err().unwrap();
        assert_eq!(error, "the user may read no table of it");
        let grant = format!("GRANT USAGE ON SCHEMA main TO {user}; GRANT SELECT, INSERT (id) ON main.items TO {user}");
        postgres.admin.batch_execute(&grant).await.unwrap();
        let error = try_open(user, Some(&["items", "hidden"])).await.err().unwrap();
        assert_eq!(error, "main.hidden: the user has no SELECT privilege on it");

        let items = try_open(user, Some(&["items"])).await.unwrap();
        assert_eq!(items.set_grants(everything()).await.unwrap(), []);
        let limited = table(&items, "main", "items");
        assert_eq!(limited.verbs, ["select", "insert"]);
        assert_eq!(limited.refused.iter().map(|(verb, _)| verb.as_str()).collect::<Vec<_>>(), ["update", "delete"]);
        let named = vec![GrantSpec::new("main", "items", "update", None)];
        let problems = items.set_grants(named).await.unwrap();
        assert!(problems[0].1.contains("no UPDATE privilege"), "{problems:?}");
        items.set_grants(everything()).await.unwrap();
        postgres.admin.batch_execute(&format!("REVOKE ALL ON main.items FROM {user}")).await.unwrap();
        let (again, _) = items.refreshed().await.unwrap().unwrap();
        assert_eq!(again.unservable().len(), 1);
        postgres.admin.batch_execute(&format!("DROP OWNED BY {user}; DROP ROLE {user}")).await.unwrap();
    });
}

#[test]
fn named_table_that_is_gone_is_a_problem() {
    run(async {
        let postgres = InPostgres::make(&[]).await;
        postgres
            .admin
            .batch_execute("DROP TABLE main.hidden; ALTER TABLE main.items ADD COLUMN more int")
            .await
            .unwrap();
        let (again, problems) = postgres.provider().reopened().await.unwrap().unwrap();
        assert_eq!(names(&*again), ["main.items"]);
        assert_eq!(table(&*again, "main", "items").columns.fields().len(), 5);
        assert_eq!(problems.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), ["main.hidden"]);
    });
}

#[test]
fn database_of_any_name() {
    run(async {
        let postgres = InPostgres::make(&[]).await;
        let name = r"n6k fusion's \ rust";
        let drop = format!("DROP DATABASE IF EXISTS \"{name}\"");
        postgres.admin.execute(&drop, &[]).await.unwrap();
        postgres.admin.execute(&format!("CREATE DATABASE \"{name}\""), &[]).await.unwrap();
        assert_eq!(names(&*open(name, 5432, &[]).await), [""; 0]);
        postgres.admin.execute(&format!("{drop} WITH (FORCE)"), &[]).await.unwrap();
    });
}

#[test]
fn blocked_networks_are_not_reached() {
    run(async {
        let _held = InPostgres::make(&[]).await;
        let error = try_open_blocking(&BlockNetworks::sandbox()).await.err().unwrap();
        assert!(error.contains("blocked network"), "{error}");
        let elsewhere = BlockNetworks::parse(&["10.0.0.0/8"]).unwrap();
        let opened = try_open_blocking(&elsewhere).await.unwrap();
        opened.set_grants(everything()).await.unwrap();
        assert!(!opened.tables().is_empty());
    });
}
