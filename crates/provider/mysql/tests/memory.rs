//! A program of its own, for its allocator. Needs the MySQL that `mysql.rs` does.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::{StreamExt, TryStreamExt};
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Opts};
use n6k_fusion_common::context::{self, Scope};
use n6k_fusion_common::memory::{ClientMemory, ServerMemory};
use n6k_fusion_common::net::BlockNetworks;
use n6k_fusion_common::wire::plan::Work;
use n6k_fusion_core::Core;
use n6k_fusion_host_sql::Planner;
use n6k_fusion_protocol::provider::{Error, Provider};
use n6k_fusion_protocol::substrait::proto::Plan;
use n6k_fusion_provider_mysql::MySqlProvider;
use n6k_fusion_serving::sql::{Sql as _, SqlDialect};
use n6k_fusion_testing::memory::{everything, holding, row};
use n6k_fusion_testing::run;

struct Measured;

static HELD: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Measured {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let held = HELD.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
        PEAK.fetch_max(held, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size(), Ordering::Relaxed);
        unsafe { System.dealloc(at, layout) }
    }
}

#[global_allocator]
static MEASURED: Measured = Measured;

const MB: usize = 1 << 20;
const LIMIT: usize = 16 * MB;

/// What was held at once while `work` ran, beyond what was before it, in MB.
async fn grew<T>(work: impl Future<Output = T>) -> (T, usize) {
    let before = HELD.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let done = work.await;
    (done, PEAK.load(Ordering::Relaxed).saturating_sub(before) / MB)
}

/// As a client that may use `LIMIT`.
fn limited<F: Future>(work: F) -> impl Future<Output = F::Output> {
    let memory = Arc::new(ClientMemory::new(Arc::new(ServerMemory::new(1024 * MB, LIMIT))));
    context::scope(Scope { memory, ..Scope::default() }, work)
}

/// `d.main.items`, of `rows` rows of `width` bytes, and `o.main.items`, of one row that joins it.
async fn made(rows: usize, width: usize) -> Core {
    let url = std::env::var("N6K_FUSION_MYSQL_URL").unwrap_or_else(|_| "mysql://root@localhost:3306".to_owned());
    let mut admin = Conn::new(Opts::from_url(&url).unwrap()).await.expect("these tests need a MySQL on localhost");
    let sql = format!(
        "SET cte_max_recursion_depth = 1000000; DROP DATABASE IF EXISTS main; CREATE DATABASE main;
         CREATE TABLE main.items (id BIGINT PRIMARY KEY, name MEDIUMTEXT, price DOUBLE, cat TEXT);
         INSERT INTO main.items WITH RECURSIVE n (id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < {rows})
             SELECT id, REPEAT('x', {width}), 1, 'x' FROM n"
    );
    admin.query_drop(sql).await.unwrap();
    let provider = MySqlProvider::connect(&url, None, &BlockNetworks::default()).await.unwrap();
    assert_eq!(provider.set_grants(everything()).await.unwrap(), []);
    Core::new(vec![("d".to_owned(), Arc::new(provider) as _), ("o".to_owned(), holding(&[row(7, "a", 1.0, "x")]))])
}

async fn planned(core: &Core, sql: &str) -> Plan {
    let planned = Planner.plan(sql, SqlDialect::DuckDb, core, &[], Some("d")).await.map_err(|e| e.message).unwrap();
    let Work::Read(plan) = planned.work else { panic!("a read") };
    *plan
}

/// How many rows each of `sqls` gives, all read in turns by one transaction.
async fn counted(core: &Core, single_read: bool, sqls: &[&str]) -> Result<Vec<usize>, Error> {
    let mut transaction = core.begin(single_read).await?;
    let mut open = Vec::new();
    for sql in sqls {
        open.push((transaction.read(planned(core, sql).await).await?.batches, 0, false));
    }
    while open.iter().any(|(_, _, done)| !done) {
        for (batches, count, done) in &mut open {
            match batches.next().await.transpose()? {
                Some(batch) => *count += batch.num_rows(),
                None => *done = true,
            }
        }
    }
    let counts = open.iter().map(|(_, count, _)| *count).collect();
    drop(open);
    transaction.commit().await?;
    Ok(counts)
}

/// One test: each would count what another holds.
#[test]
fn limits_hold() {
    run(async {
        let all = "SELECT * FROM items";
        // 48 MB, of narrow rows and of wide.
        for (rows, width) in [(48_000, 1000), (480, 100_000)] {
            let core = made(rows, width).await;
            for (single_read, sqls, expected) in [
                (true, vec![all], vec![rows]),
                (false, vec![all], vec![rows]),
                (false, vec!["SELECT * FROM items ORDER BY id DESC"], vec![rows]),
                (false, vec![all, all], vec![rows, rows]),
            ] {
                let (counts, grew) = grew(limited(counted(&core, single_read, &sqls))).await;
                assert_eq!(counts.as_ref().ok(), Some(&expected), "{sqls:?} of {width} bytes: {counts:?}");
                assert!(grew < 40, "{sqls:?} of {width} bytes: {grew} MB were held");
            }
        }
        joined_rows_are_not_held().await;
        reader_that_stops_holds_no_cursor().await;
    });
}

/// The side a join holds is the left one, which is small here.
async fn joined_rows_are_not_held() {
    let core = made(48_000, 1000).await;
    let sql = "SELECT i.id, i.name FROM o.main.items o JOIN d.main.items i ON i.cat = o.cat";
    let (counts, grew) = grew(limited(counted(&core, true, &[sql]))).await;
    assert_eq!(counts.unwrap(), [48_000]);
    assert!(grew < 40, "{grew} MB were held");
}

async fn reader_that_stops_holds_no_cursor() {
    let core = made(48_000, 1000).await;
    let mut transaction = core.begin(false).await.unwrap();
    let mut rows = transaction.read(planned(&core, "SELECT * FROM items").await).await.unwrap().batches;
    assert!(rows.next().await.unwrap().is_ok());
    drop(rows);
    let left = "SELECT count(*) FROM items WHERE id > 47999";
    let again = transaction.read(planned(&core, left).await).await.unwrap().batches;
    assert_eq!(again.try_collect::<Vec<_>>().await.unwrap().len(), 1);
    let url = std::env::var("N6K_FUSION_MYSQL_URL").unwrap_or_else(|_| "mysql://root@localhost:3306".to_owned());
    let mut admin = Conn::new(Opts::from_url(&url).unwrap()).await.unwrap();
    let open = "SELECT count(*) FROM performance_schema.prepared_statements_instances";
    let closed = async {
        while admin.query_first::<u64, _>(open).await.unwrap() != Some(0) {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), closed).await.expect("a cursor is left open");
    transaction.commit().await.unwrap();
}
