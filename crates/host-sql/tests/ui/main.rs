//! What `ui` sends, and what DuckDB reads another way than others: each answers as DuckDB does, or is refused.

#[path = "../asking/mod.rs"]
mod asking;
mod casts;
mod charts;
mod functions;
mod joins;
mod moments;
mod ordering;
mod series;

use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::array_value_to_string;
use n6k_fusion_common::context::Context;
use n6k_fusion_common::types::Type;
use n6k_fusion_host_sql::{Local, Ran, Rows};
use n6k_fusion_protocol::provider::Provider;
use n6k_fusion_provider_duckdb::{DuckDb, DuckDbProvider, Settings};
use n6k_fusion_serving::served::Served;
use n6k_fusion_serving::sql::SqlDialect;
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{Memory, Row, everything, open_to_all, row};
use n6k_fusion_testing::{run, serving};
use tokio::runtime::Handle;

use asking::{answer, ask, joined};
use n6k_fusion_crossing::frame::OP_QUERY;

fn held() -> Vec<Row> {
    vec![
        row(1, "a", 1.5, "x"),
        row(2, "b", -2.25, "y"),
        row(3, "c", 30.0, "x"),
        (4, None, Some(4.0), None),
        (5, Some("e".to_owned()), None, Some("y".to_owned())),
        row(6, "Fa", 12.0, "z"),
        row(7, "a", 1.5, "z"),
    ]
}

/// `main.items` of `held`.
fn duckdb() -> Arc<DuckDb> {
    let db = DuckDb::open(&Settings::default()).unwrap();
    let text = |of: &Option<String>| of.as_ref().map_or("NULL".to_owned(), |of| format!("'{of}'"));
    let values = held().into_iter().map(|(id, name, price, cat)| {
        let price = price.map_or("NULL".to_owned(), |price| price.to_string());
        format!("({id}, {}, {price}, {})", text(&name), text(&cat))
    });
    let values = values.collect::<Vec<_>>().join(", ");
    let made = format!(
        "CREATE TABLE items (id BIGINT PRIMARY KEY DEFAULT 99, name VARCHAR DEFAULT 'new', price DOUBLE, cat VARCHAR);
         INSERT INTO items VALUES {values};
         ATTACH ':memory:' AS other;
         CREATE TABLE other.items AS FROM items"
    );
    db.connection().unwrap().execute_batch(&made).unwrap();
    db
}

async fn served(db: Arc<DuckDb>) -> Arc<dyn Provider> {
    let provider = DuckDbProvider::open(db, None).await.unwrap();
    assert_eq!(provider.set_grants(everything()).await.unwrap(), []);
    Arc::new(provider)
}

fn texts(batches: &[RecordBatch]) -> Vec<Vec<Option<String>>> {
    let text = |column: &dyn Array, i: usize| match column.data_type() {
        _ if column.is_null(i) => None,
        DataType::Null => None,
        DataType::FixedSizeBinary(16) => {
            Some(i128::from_le_bytes(column.as_fixed_size_binary().value(i).try_into().unwrap()).to_string())
        }
        _ => Some(array_value_to_string(column, i).unwrap()),
    };
    let rows = |batch: &RecordBatch| -> Vec<Vec<Option<String>>> {
        (0..batch.num_rows()).map(|i| batch.columns().iter().map(|column| text(column, i)).collect()).collect()
    };
    batches.iter().flat_map(rows).collect()
}

fn alike(a: &[Vec<Option<String>>], b: &[Vec<Option<String>>]) -> bool {
    let number = |of: &Option<String>| of.as_ref().and_then(|of| of.parse::<f64>().ok());
    let same = |(a, b): (&Option<String>, &Option<String>)| match (number(a), number(b)) {
        (Some(a), Some(b)) => a == b || (a - b).abs() <= 1e-9 * a.abs().max(1.0),
        _ => a == b,
    };
    a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.len() == b.len() && a.iter().zip(b).all(same))
}

/// Whether its rows have an order.
fn is_ordered(sql: &str) -> bool {
    let last = sql.rfind(')').map_or(sql, |at| &sql[at..]);
    last.contains("ORDER BY") || sql.contains("POSITIONAL") || sql.contains("AS sorted")
}

#[derive(Clone, Copy)]
enum Gives {
    /// DuckDB's rows.
    Its,
    Refused(&'static str),
}
use Gives::{Its, Refused};

async fn wrong(client: &mut Client, db: &DuckDb, sql: &str, gives: Gives, is_named: bool) -> Option<String> {
    ask(client, (1, 1), OP_QUERY, sql);
    let given = answer(client, (1, 1)).await;
    match (given, gives) {
        (Err((_, message)), Refused(says)) if message.contains(says) => None,
        (Err((_, message)), _) => Some(format!("refused: {message}")),
        (Ok((rows, _)), gives) => {
            let connection = db.connection().unwrap();
            connection.execute_batch("SET arrow_lossless_conversion = false").unwrap();
            let mut statement = connection.prepare(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            let its: Vec<RecordBatch> = statement.query_arrow([]).unwrap_or_else(|e| panic!("{sql}: {e}")).collect();
            let names = |of: &[RecordBatch]| -> Option<Vec<String>> {
                Some(of.first()?.schema().fields().iter().map(|field| field.name().clone()).collect())
            };
            if is_named && names(&its) != names(&rows) {
                return Some(format!("DuckDB names {:?}, not {:?}", names(&its), names(&rows)));
            }
            let (mut its, mut ours) = (texts(&its), texts(&rows));
            if !is_ordered(sql) {
                its.sort();
                ours.sort();
            }
            match gives {
                Its if alike(&its, &ours) => None,
                Its => Some(format!("DuckDB gives {its:?}, not {ours:?}")),
                Refused(_) => Some(format!("ran, and gave {ours:?} for {its:?}")),
            }
        }
    }
}

fn local(served: Arc<Served>) -> Local {
    Local::new(served, Context::default(), Handle::current()).with_autocommit()
}

/// What is wrong with the plan of `sql`, which is to give what `sql` does.
async fn wrong_by_plan([alone, both]: &[Local; 2], sql: &str, gives: Gives) -> Option<String> {
    let (local, sql) = match sql.contains("other.") {
        true => (both, sql.replace("FROM items", "FROM db.main.items").replace("JOIN items", "JOIN db.main.items")),
        false => (alone, sql.to_owned()),
    };
    let sql = &*sql;
    let read = |rows: Rows| {
        let mut held = texts(&rows.batches);
        if !is_ordered(sql) {
            held.sort();
        }
        let columns = rows.schema.fields().iter().map(|of| (of.name().clone(), Type::try_from(of.as_ref()).unwrap()));
        (columns.collect::<Vec<_>>(), held)
    };
    let own = local.query(sql, SqlDialect::DuckDb).await.map(read).map_err(|e| e.message);
    let plan = match local.compile(sql, SqlDialect::DuckDb).await {
        Ok(plan) => plan,
        Err(e) if e.message.contains("makes no plan of") => return None,
        Err(_) if own.is_err() && matches!(gives, Refused(_)) => return None,
        Err(e) => return Some(format!("has no plan: {}", e.message)),
    };
    let ran = match local.run_plan(&plan).await {
        Ok(Ran::Rows(rows)) => Ok(read(rows)),
        Ok(_) => return Some("its plan writes".to_owned()),
        Err(e) => Err(e.message),
    };
    (own != ran).then(|| format!("gives {own:?}, and its plan {ran:?}"))
}

/// `statements`, each with what it gives of DuckDB and of a table that is scanned.
async fn check(statements: &[(&str, Gives, Gives)]) {
    check_all(statements, false).await;
}

/// `sqls`, each of which gives DuckDB's rows, under its names.
async fn check_named(sqls: &[&str]) {
    check_all(&sqls.iter().map(|sql| (*sql, Its, Its)).collect::<Vec<_>>(), true).await;
}

/// `other` has the rows of `db`.
async fn check_all(statements: &[(&str, Gives, Gives)], is_named: bool) {
    let db = duckdb();
    let all = serving([("db", served(Arc::clone(&db)).await), ("other", served(duckdb()).await)]);
    let mut duck = joined(&all, &["db", "other"]).await;
    let of_duckdb = [local(serving([("db", served(Arc::clone(&db)).await)])), local(all)];
    let memory = || open_to_all(Memory::new(&held()));
    let all = serving([("db", memory()), ("other", memory())]);
    let mut scan = joined(&all, &["db", "other"]).await;
    let of_scan = [local(serving([("db", memory())])), local(all)];
    let mut wrongs = Vec::new();
    for (sql, in_duckdb, scanned) in statements {
        for (of, client, gives) in [("duckdb", &mut duck, in_duckdb), ("scan", &mut scan, scanned)] {
            if let Some(wrong) = wrong(client, &db, sql, *gives, is_named).await {
                wrongs.push(format!("{of}: {sql}\n    {wrong}"));
            }
        }
        for (of, locals, gives) in [("duckdb", &of_duckdb, in_duckdb), ("scan", &of_scan, scanned)] {
            if let Some(wrong) = wrong_by_plan(locals, sql, *gives).await {
                wrongs.push(format!("{of}, by plan: {sql}\n    {wrong}"));
            }
        }
    }
    assert!(wrongs.is_empty(), "{}", wrongs.join("\n"));
}
