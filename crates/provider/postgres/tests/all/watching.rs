//! What tells that the schema has changed, and what does not count as a change.

use std::time::Duration;

use n6k_fusion_core::database::Database;
use n6k_fusion_provider_postgres::{PostgresDatabase, TRIGGER, WatchError};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::run;
use tokio::time::timeout;

use crate::upstream::InPostgres;

const SOON: Duration = Duration::from_secs(5);
const DROP: &str = "DROP EVENT TRIGGER IF EXISTS n6k_ddl; DROP FUNCTION IF EXISTS n6k_notify()";

fn columns(database: &PostgresDatabase) -> usize {
    database.table("main", "items").unwrap().columns.iter().count()
}

#[test]
fn only_a_change_is_one() {
    run(async {
        let postgres = InPostgres::make(&[]).await;
        assert!(postgres.served.refreshed().await.unwrap().is_none());
        postgres.admin.batch_execute("INSERT INTO main.items VALUES (9, 'z', 1, 'x')").await.unwrap();
        assert!(postgres.served.refreshed().await.unwrap().is_none());
        let more = "ALTER TABLE main.items ADD COLUMN more int";
        postgres.admin.batch_execute(more).await.unwrap();
        let (mut now, _) = postgres.served.refreshed().await.unwrap().unwrap();
        for change in [
            "ALTER TABLE main.items DROP CONSTRAINT items_pkey",
            "ALTER TABLE main.items ALTER COLUMN name TYPE varchar",
            "ALTER TABLE main.items ALTER COLUMN cat SET NOT NULL",
        ] {
            postgres.admin.batch_execute(change).await.unwrap();
            let refreshed = now.refreshed().await.unwrap();
            now = refreshed.unwrap_or_else(|| panic!("{change}")).0;
        }
        assert!(now.refreshed().await.unwrap().is_none());
    });
}

#[test]
fn changes_are_heard() {
    run(async {
        let postgres = InPostgres::make(&[]).await;
        postgres.admin.batch_execute(DROP).await.unwrap();
        assert!(matches!(postgres.served.changes().await, Err(WatchError::NoTrigger)));
        postgres.admin.batch_execute(TRIGGER).await.unwrap();
        let mut changes = postgres.served.changes().await.unwrap();

        postgres.admin.batch_execute("ALTER TABLE main.items ADD COLUMN more int").await.unwrap();
        timeout(SOON, changes.next()).await.unwrap().unwrap();
        assert_eq!(columns(&postgres.served.refreshed().await.unwrap().unwrap().0), 5);

        let end = "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                   WHERE datname = current_database() AND application_name = 'n6k-fusion schema changes'";
        postgres.admin.batch_execute(end).await.unwrap();
        assert!(matches!(timeout(SOON, changes.next()).await.unwrap(), Err(WatchError::Lost(_))));
        timeout(SOON, changes.next()).await.unwrap().unwrap();
        postgres.admin.batch_execute("DROP TABLE main.hidden").await.unwrap();
        timeout(SOON, changes.next()).await.unwrap().unwrap();

        postgres.admin.batch_execute("ALTER EVENT TRIGGER n6k_ddl DISABLE").await.unwrap();
        assert!(matches!(postgres.served.changes().await, Err(WatchError::Disabled(name)) if name == "n6k_ddl"));
        postgres.admin.batch_execute(end).await.unwrap();
        assert!(timeout(SOON, changes.next()).await.unwrap().is_err());
        let deaf = timeout(Duration::from_secs(2), changes.next()).await;
        assert!(deaf.is_err(), "it listens without a trigger");
        postgres.admin.batch_execute("ALTER EVENT TRIGGER n6k_ddl ENABLE").await.unwrap();
        timeout(SOON, changes.next()).await.unwrap().unwrap();
        postgres.admin.batch_execute(DROP).await.unwrap();
    });
}

#[test]
fn a_trigger_gone_while_listening_is_noticed() {
    run(async {
        let postgres = InPostgres::make(&[]).await;
        postgres.admin.batch_execute(DROP).await.unwrap();
        postgres.admin.batch_execute(TRIGGER).await.unwrap();
        let mut changes = postgres.served.changes().await.unwrap().checking_every(Duration::from_millis(100));

        postgres.admin.batch_execute("ALTER EVENT TRIGGER n6k_ddl DISABLE").await.unwrap();
        assert!(matches!(timeout(SOON, changes.next()).await.unwrap(), Err(WatchError::Disabled(_))));
        postgres.admin.batch_execute("ALTER EVENT TRIGGER n6k_ddl ENABLE").await.unwrap();
        timeout(SOON, changes.next()).await.unwrap().unwrap();
        postgres.admin.batch_execute(DROP).await.unwrap();
    });
}

#[test]
fn unheard_after_an_outage_is_told() {
    run(async {
        let postgres = InPostgres::make(&[]).await;
        postgres.admin.batch_execute(DROP).await.unwrap();
        postgres.admin.batch_execute(TRIGGER).await.unwrap();
        let mut changes = postgres.served.changes().await.unwrap();

        drop(postgres.served.outage().begin("down", "a test".to_owned()));
        postgres.admin.batch_execute("ALTER EVENT TRIGGER n6k_ddl DISABLE").await.unwrap();
        let end = "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                   WHERE datname = current_database() AND application_name = 'n6k-fusion schema changes'";
        postgres.admin.batch_execute(end).await.unwrap();
        assert!(matches!(timeout(SOON, changes.next()).await.unwrap(), Err(WatchError::Lost(_))));
        assert!(matches!(timeout(SOON, changes.next()).await.unwrap(), Err(WatchError::Disabled(_))));
        postgres.admin.batch_execute("ALTER EVENT TRIGGER n6k_ddl ENABLE").await.unwrap();
        timeout(SOON, changes.next()).await.unwrap().unwrap();
        postgres.admin.batch_execute(DROP).await.unwrap();
    });
}
