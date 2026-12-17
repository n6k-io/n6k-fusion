//! Which of the upstream's tables are served, and how they are read again.

use n6k_fusion_core::database::Database;
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::run;

use crate::upstream::{InPostgres, open_all};

fn names(database: &dyn Database) -> Vec<String> {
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
        let items = reader.table("main", "items").unwrap();
        assert_eq!((items.primary_keys, items.row_ids), (vec!["id".to_owned()], true));
        assert!(!reader.table("side", "parted").unwrap().row_ids);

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
fn named_table_that_is_gone_is_a_problem() {
    run(async {
        let postgres = InPostgres::make(&[]).await;
        postgres
            .admin
            .batch_execute("DROP TABLE main.hidden; ALTER TABLE main.items ADD COLUMN more int")
            .await
            .unwrap();
        let (again, problems) = postgres.database().reopened().await.unwrap().unwrap();
        assert_eq!(names(&*again), ["main.items"]);
        assert_eq!(again.table("main", "items").unwrap().arrow_schema.fields().len(), 5);
        assert_eq!(problems.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), ["main.hidden"]);
    });
}
