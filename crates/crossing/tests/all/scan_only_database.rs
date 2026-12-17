//! The server knows nothing of a database but what it answers: here, that it can run a scan and nothing more.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use n6k_fusion_core::database::{Commits, Database, TableInfo};
use n6k_fusion_core::error::{ErrorKind, ProviderError};
use n6k_fusion_core::grants::{Governed, GrantSpec};
use n6k_fusion_core::transaction::Transaction;
use n6k_fusion_core::types::Type;
use n6k_fusion_core::write::{Output, Plan};
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{batch, info, items, row, rows};
use n6k_fusion_testing::plans::{self, Functions, captured, field, filter, literal};
use n6k_fusion_testing::{run, serving};

/// `main.items`, holding three rows.
#[derive(Default)]
struct OnlyScans {
    told: Mutex<Vec<String>>,
}

struct Nothing;

#[async_trait]
impl Transaction for Nothing {
    async fn commit(&self) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl Database for OnlyScans {
    fn tables(&self) -> Vec<TableInfo> {
        vec![info("items", &items(), &["select", "update"])]
    }

    fn can_run(&self, read: &LogicalPlan) -> bool {
        matches!(read, LogicalPlan::TableScan(_))
    }

    fn commits(&self) -> Commits {
        Commits::Transactions
    }

    async fn begin(&self, _: bool) -> Result<Arc<dyn Transaction>> {
        Ok(Arc::new(Nothing))
    }

    async fn execute(&self, _: Arc<dyn Transaction>, plan: Plan) -> Result<Output> {
        let plan = match plan {
            Plan::Read(plan) => plan,
            Plan::Write(_) => return Err(ProviderError::of(ErrorKind::Other, "closed on Sundays")),
        };
        self.told.lock().unwrap().push(plan.display().to_string());
        let LogicalPlan::TableScan(scan) = &plan else {
            return Err(DataFusionError::Internal("more than a scan".to_owned()));
        };
        let held = batch(&[row(1, "ann", 1.0, "x"), row(2, "bob", 2.0, "y"), row(3, "cy", 3.0, "x")]);
        let names = scan.projected_schema.fields().iter().map(|f| held.schema().index_of(f.name()).unwrap());
        let read = held.project(&names.collect::<Vec<_>>())?;
        let schema = read.schema();
        Ok(Output::Rows(Box::pin(RecordBatchStreamAdapter::new(schema, futures::stream::iter([Ok(read)])))))
    }

    fn has_function(&self, _: &str, _: &[Type]) -> bool {
        true
    }
}

/// SELECT * FROM items WHERE upper(name) = 'BOB'
#[test]
fn server_does_what_the_database_cannot() {
    run(async {
        let database = Arc::new(OnlyScans::default());
        let mut client = Client::new(&serving([("db", database.clone())]), &["db"]).await;
        let mut functions = Functions::default();
        let upper = functions.call("upper", "string", &[field(1)]);
        let is_bob = functions.call("equal", "bool", &[upper, literal("string", "BOB")]);
        let plan = functions.declared_in(plans::query(filter(plans::table(&["db", "main", "items"]), is_bob), 4));
        assert_eq!(rows(&client.alone(1, &plan).await.unwrap()), [row(2, "bob", 2.0, "y")]);
        let told = database.told.lock().unwrap().clone();
        assert!(told.len() == 1 && told[0].starts_with("TableScan"), "{told:?}");
    });
}

/// It is told which rows a client may see in what it is to read, so that it cannot read them all for want of asking.
#[test]
fn database_that_knows_no_grants_gives_no_rows() {
    run(async {
        let database = Arc::new(OnlyScans::default());
        let grants = vec![GrantSpec::new("main", "items", "select", Some("cat = 'x'"))];
        let governed = Arc::new(Governed::new(database.clone(), grants).unwrap());
        let mut client = Client::new(&serving([("db", governed as _)]), &["db"]).await;
        let error = client.alone(1, &plans::all_of(&["db", "main", "items"])).await.unwrap_err();
        assert!(error.contains("cannot scan"), "{error}");
        assert!(database.told.lock().unwrap().is_empty());
    });
}

#[test]
fn error_of_the_database_reaches_the_client() {
    run(async {
        let database = Arc::new(OnlyScans::default());
        let mut client = Client::new(&serving([("db", database)]), &["db"]).await;
        let error = client.alone(1, &captured("update", &[])).await.unwrap_err();
        assert!(error.contains("closed on Sundays"), "{error}");
    });
}
