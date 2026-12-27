//! What `ui` sends, and what DuckDB reads another way than others: each answers as DuckDB does, or is refused.

#[expect(dead_code, reason = "it takes what is refused as an answer")]
mod asking;

use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::array_value_to_string;
use n6k_fusion_protocol::provider::Provider;
use n6k_fusion_provider_duckdb::{DuckDb, DuckDbProvider, Settings};
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{Memory, Row, everything, open_to_all, row};
use n6k_fusion_testing::{run, serving};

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
         INSERT INTO items VALUES {values}"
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
    last.contains("ORDER BY") || sql.contains("POSITIONAL")
}

#[derive(Clone, Copy)]
enum Gives {
    /// DuckDB's rows.
    Its,
    Refused(&'static str),
}
use Gives::{Its, Refused};

async fn wrong(client: &mut Client, db: &DuckDb, sql: &str, gives: Gives) -> Option<String> {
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

/// `statements`, each with what it gives of DuckDB and of a table that is scanned.
async fn check(statements: &[(&str, Gives, Gives)]) {
    let db = duckdb();
    let all = serving([("db", served(Arc::clone(&db)).await)]);
    let mut duck = joined(&all, &["db"]).await;
    let all = serving([("db", open_to_all(Memory::new(&held())))]);
    let mut scan = joined(&all, &["db"]).await;
    let mut wrongs = Vec::new();
    for (sql, in_duckdb, scanned) in statements {
        for (of, client, gives) in [("duckdb", &mut duck, in_duckdb), ("scan", &mut scan, scanned)] {
            if let Some(wrong) = wrong(client, &db, sql, *gives).await {
                wrongs.push(format!("{of}: {sql}\n    {wrong}"));
            }
        }
    }
    assert!(wrongs.is_empty(), "{}", wrongs.join("\n"));
}

/// `build-query.ts`, `filters-to-where.ts` and `resolve-scalar.ts`.
#[test]
fn charts() {
    run(check(&[
        ("SELECT * FROM items", Its, Its),
        ("SELECT * FROM items WHERE \"cat\" IN ('x', 'y') ORDER BY id LIMIT 1", Its, Its),
        ("SELECT \"name\" AS \"x\", \"price\" AS \"y\" FROM items", Its, Its),
        ("SELECT \"name\" AS \"x\", (price * 2) AS \"y\" FROM (SELECT * FROM items WHERE id > 2) AS _src", Its, Its),
        ("SELECT \"cat\" AS \"x\", (sum(price)) AS \"y\" FROM items GROUP BY \"x\"", Its, Its),
        ("SELECT \"cat\" AS \"x\", (count(*)) AS \"y\" FROM items WHERE \"name\" ILIKE '%a%' GROUP BY \"x\"", Its, Its),
        ("SELECT \"cat\" AS \"x\", (count(*)) AS \"y\" FROM items WHERE \"name\" ILIKE 'f%' GROUP BY \"x\"", Its, Its),
        ("SELECT \"cat\" AS \"x\", AVG(\"price\") AS \"y\" FROM items GROUP BY \"x\"", Its, Its),
        ("SELECT \"cat\" AS \"x\", SUM(\"id\") AS \"y\" FROM items GROUP BY \"x\"", Its, Its),
        (
            "SELECT \"cat\" AS \"x\", MIN(\"price\") AS \"lo\", MAX(\"price\") AS \"hi\" FROM items GROUP BY \"x\"",
            Its,
            Its,
        ),
        ("SELECT \"cat\" AS \"x\", MEDIAN(\"price\") AS \"y\" FROM items GROUP BY \"x\"", Its, Its),
        ("SELECT AVG(\"price\") - STDDEV(\"price\") AS lo FROM items", Its, Its),
        ("SELECT AVG(\"price\") - STDDEV(\"price\") / SQRT(COUNT(\"price\")) AS lo FROM items", Its, Its),
        ("SELECT PERCENTILE_CONT(0.025) WITHIN GROUP (ORDER BY \"price\") AS lo FROM items", Its, Its),
        ("SELECT (row_number() OVER ()) > 0 AS \"x\" FROM items", Its, Its),
        ("SELECT id FROM items WHERE \"id\" = '3'", Its, Its),
        ("SELECT id FROM items WHERE \"price\" >= '4' AND (cat = 'z' OR cat IS NULL)", Its, Its),
        ("SELECT id FROM items WHERE \"cat\" NOT IN ('x')", Its, Its),
        ("SELECT id FROM items WHERE \"cat\" != 'x' AND \"name\" IS NOT NULL", Its, Its),
    ]));
}

/// `build-histogram-sql.ts`.
fn histogram(col: &str, bounds: &str, bins: &str, value: &str, (hue, spine): (&str, &str)) -> String {
    let of = |with: &str| if hue.is_empty() { String::new() } else { with.replace('$', hue) };
    format!(
        "WITH bounds AS (SELECT {bounds}),
         params AS (SELECT lo, hi, {bins} AS n_bins FROM bounds),
         binned AS (
           SELECT LEAST(CAST(FLOOR(({col} - lo) / ((hi - lo) / n_bins)) AS INTEGER) + 1, n_bins) AS bin{}
           FROM items, params WHERE {col} BETWEEN params.lo AND params.hi
         ),
         counts AS (SELECT bin{}, count(*) AS c FROM binned GROUP BY bin{}),
         spine AS (
           SELECT g.bin{spine}
         )
         SELECT params.lo + (spine.bin - 1) * (params.hi - params.lo) / params.n_bins AS bin_start,
           params.lo + spine.bin * (params.hi - params.lo) / params.n_bins AS bin_end, {value} AS value{}
         FROM spine LEFT JOIN counts ON counts.bin = spine.bin{} CROSS JOIN params ORDER BY spine.bin{}",
        of(", \"$\" AS hue"),
        of(", hue"),
        of(", hue"),
        of(", spine.hue AS hue"),
        of(" AND counts.hue IS NOT DISTINCT FROM spine.hue"),
        of(", spine.hue"),
    )
}

#[test]
fn histograms() {
    const UNNEST: Gives = Refused("Unsupported plan type: Unnest");
    const BINS: &str = " FROM (SELECT unnest(generate_series(1, (SELECT n_bins FROM params))) AS bin) g";
    const HUES: &str = ", h.hue FROM (SELECT unnest(generate_series(1, (SELECT n_bins FROM params))) AS bin) g \
                        CROSS JOIN (SELECT DISTINCT hue FROM binned) h";
    let bounds = |col: &str| format!("min({col}) AS lo, max({col}) AS hi FROM items");
    let (count, all) = ("COALESCE(counts.c, 0)", "(SELECT count(*) FROM binned)");
    let share = format!("CAST({count} AS DOUBLE) / {all}");
    let width = "GREATEST(1, CAST(CEIL((hi - lo) / 5) AS INTEGER))";
    let made = [
        histogram("\"price\"", &bounds("price"), "4", count, ("", BINS)),
        histogram("\"price\"", &bounds("price"), "4", &share, ("", BINS)),
        histogram("\"price\"", &bounds("price"), width, count, ("", BINS)),
        histogram("\"price\"", "0 AS lo, 10 AS hi", "3", count, ("", BINS)),
        histogram("\"price\"", &bounds("price"), "4", count, ("cat", HUES)),
        histogram("\"id\"", &bounds("id"), "4", count, ("", BINS)),
    ];
    let statements: Vec<_> = made.iter().map(|sql| (&**sql, UNNEST, UNNEST)).collect();
    run(check(&statements));
}

#[test]
fn positional_joins() {
    run(check(&[
        (
            "SELECT * FROM (SELECT \"x\" FROM (SELECT name FROM items ORDER BY id) AS _r(\"x\")) \
             POSITIONAL JOIN (SELECT \"y\" FROM (SELECT price FROM items ORDER BY id) AS _r(\"y\"))",
            Its,
            Its,
        ),
        (
            "SELECT * FROM (SELECT cat, sum(price) AS s FROM items GROUP BY cat ORDER BY cat DESC) a \
             POSITIONAL JOIN (SELECT id FROM items ORDER BY price DESC, id LIMIT 6) b \
             POSITIONAL JOIN (SELECT DISTINCT name FROM items ORDER BY name) c",
            Its,
            Its,
        ),
        (
            "SELECT * FROM (SELECT * FROM (VALUES (1, 'drop'), (2, 'drop')) t(a, b)) \
             POSITIONAL JOIN (SELECT id FROM items ORDER BY id)",
            Refused("ORDER BY"),
            Refused("ORDER BY"),
        ),
    ]));
}

#[test]
fn operators() {
    run(check(&[
        ("SELECT id ^ 2 FROM items", Refused("power(a, b)"), Refused("power(a, b)")),
        ("SELECT 2 * id ^ 2 FROM items", Refused("power(a, b)"), Refused("power(a, b)")),
        ("SELECT id / 2 FROM items", Refused("/(BIGINT, BIGINT)"), Refused("/(BIGINT, BIGINT)")),
        ("SELECT price / 2 FROM items", Its, Its),
        ("SELECT price / id FROM items", Its, Its),
        ("SELECT price / 0 FROM items", Its, Its),
        ("SELECT id // 2 FROM items", Refused("DIV"), Refused("DIV")),
        ("SELECT id % 3 FROM items", Its, Its),
        ("SELECT -id % 3 FROM items", Its, Its),
        ("SELECT id % 0 FROM items", Refused("ivision by zero"), Refused("Divide by zero")),
        ("SELECT id & 3 FROM items", Its, Its),
        (
            "SELECT id | 1 & 2 FROM items",
            Refused("beside each other without parentheses"),
            Refused("beside each other without parentheses"),
        ),
        (
            "SELECT id & 1 | 2 & 4 FROM items",
            Refused("beside each other without parentheses"),
            Refused("beside each other without parentheses"),
        ),
        (
            "SELECT 1 | id << 1 FROM items",
            Refused("beside each other without parentheses"),
            Refused("beside each other without parentheses"),
        ),
        (
            "SELECT id << 1 & 6 FROM items",
            Refused("beside each other without parentheses"),
            Refused("beside each other without parentheses"),
        ),
        ("SELECT id >> 1 FROM items", Its, Its),
        ("SELECT id << 1 + 1 FROM items", Its, Its),
        ("SELECT name || 'q' FROM items", Its, Its),
        ("SELECT name || id FROM items", Its, Its),
        ("SELECT id | 1 = 3 FROM items", Its, Its),
        ("SELECT id == 1 FROM items", Its, Its),
        ("SELECT xor(id, 3) FROM items", Refused("Invalid function"), Refused("Invalid function")),
        ("SELECT power(id, 2) FROM items", Its, Its),
        ("SELECT NOT id = 1 AND id = 2 FROM items", Its, Its),
        ("SELECT -id ** 2 FROM items", Refused("ParserError"), Refused("ParserError")),
        ("SELECT name ~ 'a' FROM items", Its, Its),
        ("SELECT name || id + 1 FROM items", Refused("Cannot coerce"), Refused("Cannot coerce")),
        ("SELECT 'q' || id * 2 FROM items", Refused("Cannot coerce"), Refused("Cannot coerce")),
        ("SELECT id + 1 || 'q' FROM items", Refused("Cannot coerce"), Refused("Cannot coerce")),
        ("SELECT 'q' || id | 1 FROM items", Refused("Cannot infer"), Refused("Cannot infer")),
        ("SELECT id | 1 + 1 FROM items", Its, Its),
        ("SELECT id | 1 IN (3, 5) FROM items", Its, Its),
        ("SELECT id | 1 BETWEEN 3 AND 5 FROM items", Its, Its),
        ("SELECT id & 1 | 4 FROM items", Its, Its),
        (
            "SELECT id | 4 & 1 FROM items",
            Refused("beside each other without parentheses"),
            Refused("beside each other without parentheses"),
        ),
        ("SELECT id & (1 | 4) FROM items", Its, Its),
        ("SELECT ~id & 3 FROM items", Refused("BitwiseNot"), Refused("BitwiseNot")),
        ("SELECT id = 1 IS NULL FROM items", Its, Its),
        ("SELECT name || 'q' = 'aq' FROM items", Its, Its),
        ("SELECT name || 'q' LIKE 'a%' FROM items", Its, Its),
        ("SELECT -id::VARCHAR FROM items", Refused("Unary operator"), Refused("Unary operator")),
        ("SELECT NOT name IS NULL FROM items", Its, Its),
        ("SELECT id FROM items WHERE name NOT LIKE 'a' AND id > 2 OR id = 1", Its, Its),
        ("SELECT TRY_CAST(name AS INTEGER) FROM items", Its, Its),
        ("SELECT CAST(id AS DOUBLE) / 2 FROM items", Its, Its),
        ("SELECT round(price) FROM items", Its, Its),
        ("SELECT 1.5 * id FROM items", Its, Its),
        ("SELECT 7 / 2", Refused("/(BIGINT, BIGINT)"), Refused("/(BIGINT, BIGINT)")),
        ("SELECT id FROM items WHERE name LIKE 'F_'", Its, Its),
        ("SELECT id FROM items ORDER BY price DESC LIMIT 1", Its, Its),
        ("SELECT id FROM items ORDER BY price, id", Its, Its),
        ("SELECT id FROM items ORDER BY price DESC, id", Its, Its),
        ("SELECT id, row_number() OVER (ORDER BY price DESC, id) FROM items", Its, Its),
    ]));
}

#[test]
fn casts_of_fractions() {
    run(check(&[
        ("SELECT CAST(price * 2.5 AS INTEGER) FROM items", Its, Its),
        ("SELECT CAST(price AS BIGINT) FROM items", Its, Its),
        ("SELECT price::INTEGER FROM items", Its, Its),
        ("SELECT CAST(CAST(id AS DOUBLE) / 2 AS BIGINT), CAST(CAST(-id AS DOUBLE) / 2 AS BIGINT) FROM items", Its, Its),
        ("SELECT CAST(CAST(CAST(id AS DOUBLE) / 2 AS DECIMAL(5, 1)) AS BIGINT) FROM items", Its, Its),
        ("SELECT CAST(CAST(CAST(-id AS DOUBLE) / 2 AS DECIMAL(5, 1)) AS INTEGER) FROM items", Its, Its),
        ("SELECT CAST(CAST(price AS FLOAT) AS SMALLINT) FROM items", Its, Its),
        ("SELECT TRY_CAST(price * 1000 AS SMALLINT), TRY_CAST(price AS INTEGER) FROM items", Its, Its),
        ("SELECT CAST(1.5 AS BIGINT)", Its, Its),
        ("SELECT id FROM items WHERE CAST(price AS BIGINT) = 2", Its, Its),
        ("SELECT id FROM items WHERE CAST(CAST(price AS DECIMAL(9, 2)) AS BIGINT) = 2", Its, Its),
        ("SELECT id FROM items WHERE id = CAST(1.5 AS BIGINT)", Its, Its),
        ("SELECT CAST(price AS BIGINT) AS p, count(*) FROM items GROUP BY p", Its, Its),
    ]));
}

#[test]
#[ignore = "a constant with a fraction is a decimal in DuckDB, and a float here"]
fn casts_of_constants_half_way() {
    run(check(&[
        ("SELECT CAST(2.5 AS BIGINT)", Its, Its),
        ("SELECT CAST(id + 0.5 AS BIGINT), CAST(-id - 0.5 AS INTEGER) FROM items", Its, Its),
    ]));
}

/// `table-data.tsx`.
#[test]
fn edits() {
    run(async {
        for sql in [
            "INSERT INTO items DEFAULT VALUES",
            "INSERT INTO items (\"id\", \"name\") VALUES (10, 'it''s')",
            "UPDATE items SET \"price\" = 7.5 WHERE \"id\" = 3",
            "UPDATE items SET \"name\" = NULL WHERE \"id\" = 3",
        ] {
            let stored = |db: &DuckDb| -> Vec<RecordBatch> {
                let connection = db.connection().unwrap();
                let mut statement = connection.prepare("SELECT * FROM items ORDER BY id").unwrap();
                statement.query_arrow([]).unwrap().collect()
            };
            let (ours, its) = (duckdb(), duckdb());
            let mut client = joined(&serving([("db", served(Arc::clone(&ours)).await)]), &["db"]).await;
            asking::query(&mut client, sql).await;
            its.connection().unwrap().execute_batch(sql).unwrap();
            assert_eq!(texts(&stored(&ours)), texts(&stored(&its)), "{sql}");
        }
    });
}
