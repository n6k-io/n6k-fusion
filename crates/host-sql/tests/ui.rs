//! What `ui` sends, and what DuckDB reads another way than others: each answers as DuckDB does, or is refused.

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
    let memory = || open_to_all(Memory::new(&held()));
    let all = serving([("db", memory()), ("other", memory())]);
    let mut scan = joined(&all, &["db", "other"]).await;
    let mut wrongs = Vec::new();
    for (sql, in_duckdb, scanned) in statements {
        for (of, client, gives) in [("duckdb", &mut duck, in_duckdb), ("scan", &mut scan, scanned)] {
            if let Some(wrong) = wrong(client, &db, sql, *gives, is_named).await {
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
    let statements: Vec<_> = made.iter().map(|sql| (&**sql, Its, Its)).collect();
    run(check(&statements));
}

#[test]
fn functions() {
    let mut all = Vec::new();
    for of in ["id", "CAST(id AS INTEGER)", "price"] {
        for rows in ["", " WHERE id = 1", " WHERE id > 99"] {
            for name in ["median", "stddev", "stddev_samp", "stddev_pop", "avg"] {
                all.push(format!("SELECT {name}({of}) FROM items{rows}"));
            }
            for at in ["0", "0.5", "0.25", "1"] {
                all.push(format!("SELECT percentile_cont({at}) WITHIN GROUP (ORDER BY {of}) FROM items{rows}"));
            }
        }
    }
    for name in ["least", "greatest"] {
        for args in ["price, id", "price, NULL, 2", "name, cat", "NULL, NULL", "id, CAST(price AS INTEGER)"] {
            all.push(format!("SELECT {name}({args}) FROM items"));
        }
    }
    for unit in ["day", "week", "month", "quarter", "year"] {
        for of in ["DATE '2024-02-29'", "DATE '1969-12-31'", "TIMESTAMP '1969-12-31 23:59:59.5'"] {
            all.push(format!("SELECT date_trunc('{unit}', {of}) FROM items"));
        }
    }
    for test in ["ILIKE 'F%'", "NOT ILIKE 'f%'", "ILIKE upper(name)", "ILIKE '_A'"] {
        all.push(format!("SELECT id FROM items WHERE name {test}"));
    }
    let mut statements: Vec<_> = all.iter().map(|sql| (&**sql, Its, Its)).collect();
    statements.push(("SELECT date_trunc('decade', DATE '2024-02-29')", Refused("decade"), Refused("decade")));
    run(check(&statements));
}

const RIGHT: &str = "(SELECT id + 3 AS id, cat AS c, name FROM $.items WHERE id < 6)";

/// Each way round of how the names of the sides sort.
#[test]
fn joins_with_using() {
    joins_with_using_of("", ("a", "b"));
}

#[test]
fn joins_with_using_the_other_way_round() {
    joins_with_using_of("", ("b", "a"));
}

#[test]
fn joins_with_using_across_catalogs() {
    joins_with_using_of("other.main.", ("a", "b"));
}

#[test]
fn joins_with_using_across_catalogs_the_other_way_round() {
    joins_with_using_of("other.main.", ("b", "a"));
}

fn joins_with_using_of(catalog: &str, (l, r): (&str, &str)) {
    let mut all = Vec::new();
    let right = RIGHT.replace("$.", catalog);
    // Without a name that both sides have.
    let few = right.replace(", name", "");
    for join in ["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"] {
        let from = format!("FROM items {l} {join} {right} {r} USING (id)");
        let of_few = format!("FROM items {l} {join} {few} {r} USING (id)");
        all.extend([
            format!("SELECT * {from}"),
            format!("SELECT id, c {from}"),
            format!("SELECT {l}.id, {r}.id {from}"),
            format!("SELECT {l}.* {from}"),
            format!("SELECT {r}.* {from}"),
            format!("SELECT id {from} WHERE id > 3 ORDER BY id DESC"),
            format!("SELECT price {from} ORDER BY id"),
            format!("SELECT c AS id {from} ORDER BY id, price"),
            format!("SELECT id, count(*) AS n {from} GROUP BY id HAVING id > 2 ORDER BY id"),
            format!("SELECT id, row_number() OVER (ORDER BY id) AS n {from}"),
            format!("SELECT * {from} {join} {right} c USING (id)"),
            format!("SELECT * FROM items {l} {join} {right} {r} USING (id, name)"),
            format!("WITH t AS (SELECT * {of_few}) SELECT * FROM t {join} t u USING (id, c)"),
            format!("SELECT * FROM (SELECT * {of_few}) t WHERE id IN (SELECT id FROM items b JOIN items c USING (id))"),
            format!("SELECT * FROM items {join} {right} USING (id)"),
            format!("SELECT * {from}, (SELECT 1 AS one) o"),
            format!("SELECT id {from} UNION ALL SELECT id {from}"),
        ]);
    }
    for join in ["SEMI JOIN", "ANTI JOIN"] {
        all.push(format!("SELECT * FROM items {l} {join} {right} {r} USING (id)"));
        all.push(format!("SELECT id FROM items {l} {join} {right} {r} USING (id) ORDER BY id"));
    }
    run(check_named(&all.iter().map(|sql| &**sql).collect::<Vec<_>>()));
}

#[test]
fn joins_that_name_no_one_column() {
    let refused = |sql, says| (sql, Refused(says), Refused(says));
    run(check(&[
        refused("SELECT * FROM items a JOIN items b ON a.id = b.id JOIN items c USING (id)", "ambiguous"),
        refused("SELECT id FROM items a JOIN items b USING (id) JOIN items c ON c.id = a.id", "ambiguous"),
        refused("SELECT * FROM items a JOIN items b USING (nope)", "nope"),
        refused("SELECT * EXCLUDE (id) FROM items a JOIN items b USING (id)", "a * with more to it"),
        refused("SELECT * FROM items a NATURAL JOIN items b", "NATURAL"),
        refused("SELECT * FROM (items a JOIN items b USING (id)) t", "alias of a join"),
    ]));
}

#[test]
fn names_given_twice() {
    let mut all = Vec::new();
    for catalog in ["", "other.main."] {
        let from = format!("FROM items a JOIN {catalog}items b ON a.id = b.id + 1");
        all.extend([
            format!("SELECT a.id, b.id {from}"),
            format!("SELECT * {from}"),
            format!("SELECT a.id AS x, b.id AS x {from}"),
            format!("SELECT a.name, b.name FROM items a CROSS JOIN {catalog}items b"),
            format!("SELECT *, b.id {from}"),
        ]);
    }
    let one = [
        "SELECT id, id FROM items",
        "SELECT *, id FROM items ORDER BY id DESC",
        "SELECT *, price * 2 AS id FROM items",
        "SELECT id, price AS id, cat AS id, 1 AS one FROM items",
        "SELECT cat AS x, count(*) AS n, count(id) AS n FROM items GROUP BY x",
    ];
    run(check_named(&all.iter().map(|sql| &**sql).chain(one).collect::<Vec<_>>()));
    run(check(&[("SELECT count(*), count(*), max(id) FROM items", Its, Its)]));
}

#[test]
fn the_order_of_a_query_within_another() {
    let sorted = "(SELECT * FROM items ORDER BY id DESC) AS sorted";
    let on_top = [
        "SELECT id FROM {}",
        "SELECT id AS x FROM {} LIMIT 3",
        "SELECT name FROM {} WHERE id <> 3 LIMIT 2 OFFSET 1",
        "SELECT id + 1 FROM (SELECT * FROM {} WHERE id > 1) b WHERE id < 6",
        "SELECT sum(id) FROM (SELECT id FROM {} LIMIT 2) b",
        "SELECT (SELECT id FROM {} LIMIT 1) AS a",
        "SELECT id, row_number() OVER () AS n FROM {}",
        "SELECT sum(id) FROM (SELECT id, row_number() OVER () AS n FROM {}) b WHERE n <= 2",
        "SELECT string_agg(name, ',') FROM {} WHERE id > 1",
        "SELECT cat, string_agg(name, ',') FROM {} GROUP BY cat ORDER BY cat",
        "SELECT array_agg(id) FROM {}",
        "SELECT unnest([id, 0]) FROM {}",
        "SELECT DISTINCT ON (cat) cat, id FROM {} ORDER BY cat",
        "SELECT id FROM {} ORDER BY id",
    ];
    let mut all: Vec<String> = on_top.iter().map(|sql| sql.replace("{}", sorted)).collect();
    all.push("WITH s AS (SELECT * FROM items ORDER BY id DESC) SELECT id FROM s AS sorted LIMIT 3".to_owned());
    all.push(
        "SELECT * FROM (SELECT cat, count(*) AS n FROM items GROUP BY cat ORDER BY cat DESC) AS sorted".to_owned(),
    );
    all.push("SELECT i AS x FROM (SELECT i FROM range(50000) AS t(i) ORDER BY i DESC) AS sorted LIMIT 3".to_owned());
    run(check(&all.iter().map(|sql| (sql.as_str(), Its, Its)).collect::<Vec<_>>()));
}

#[test]
fn the_rows_of_a_union_all_come_in_turn() {
    let down = "SELECT id FROM (SELECT id FROM items ORDER BY id DESC) a";
    let up = "SELECT id FROM (SELECT id FROM other.main.items ORDER BY id) b";
    let all = [
        "SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4".to_owned(),
        "(SELECT 3 AS a UNION ALL SELECT 2.5) UNION ALL (SELECT 2 UNION ALL SELECT 1)".to_owned(),
        format!("{down} UNION ALL {up}"),
        format!("{down} UNION ALL {down}"),
        "(SELECT id FROM items ORDER BY id DESC) UNION ALL (SELECT id FROM other.main.items ORDER BY id)".to_owned(),
        "(SELECT id FROM items ORDER BY id DESC LIMIT 3) UNION ALL SELECT -1".to_owned(),
        format!("SELECT * FROM ({down} UNION ALL SELECT 1) c LIMIT 3"),
        format!("SELECT id + 1 AS x FROM ({down} UNION ALL {up}) c WHERE id > 1 LIMIT 4 OFFSET 2"),
        format!("SELECT sum(id) FROM (SELECT id FROM ({down} UNION ALL {up}) c LIMIT 2) d"),
        format!("SELECT id, row_number() OVER () AS n FROM ({down} UNION ALL {up}) c"),
        format!("WITH c AS ({down} UNION ALL {up}) SELECT id FROM c"),
        format!("SELECT unnest([id, 0]) AS x FROM ({down} UNION ALL {up}) c"),
        "SELECT i FROM range(5000) AS t(i) UNION ALL SELECT -1 UNION ALL SELECT i FROM range(3000) AS t(i)".to_owned(),
        "SELECT name FROM (SELECT * FROM items ORDER BY id DESC) a UNION ALL SELECT cat FROM other.main.items WHERE id = 1"
            .to_owned(),
    ];
    let all: Vec<String> =
        all.iter().map(|sql| format!("SELECT * FROM ({sql}) AS sorted")).chain(all.clone()).collect();
    let marked: Vec<String> = all.iter().map(|sql| format!("{sql} -- AS sorted")).collect();
    run(check(&marked.iter().map(|sql| (sql.as_str(), Its, Its)).collect::<Vec<_>>()));
}

#[test]
fn positional_joins_of_what_has_no_order() {
    let gives = |sql| (sql, Its, Its);
    run(check(&[
        gives("SELECT * FROM items a POSITIONAL JOIN items b"),
        gives("SELECT a.id, b.name FROM items a POSITIONAL JOIN (SELECT * FROM items LIMIT 2) b"),
        gives("SELECT a.id, b.id FROM items a POSITIONAL JOIN other.main.items b"),
        gives("SELECT a.id, b.id, c.id FROM items a POSITIONAL JOIN items b POSITIONAL JOIN items c"),
        gives(
            "SELECT count(a.id), sum(c.n) FROM items a JOIN items b ON a.id = b.id POSITIONAL JOIN (SELECT 1 AS n) c",
        ),
        gives("SELECT a.id, b.id FROM items a POSITIONAL JOIN items b JOIN items c ON c.id = a.id ORDER BY a.id"),
        gives(
            "SELECT * FROM (SELECT name FROM items ORDER BY id DESC) a POSITIONAL JOIN (SELECT id FROM items ORDER BY price DESC, id) b",
        ),
        gives(
            "SELECT * FROM (SELECT name FROM (SELECT * FROM items ORDER BY id DESC) s WHERE id < 6 LIMIT 3) a POSITIONAL JOIN items b",
        ),
        gives("SELECT * FROM (SELECT id FROM items ORDER BY id DESC) a POSITIONAL JOIN range(9) b"),
        gives("SELECT * FROM range(3) a POSITIONAL JOIN (SELECT id FROM items WHERE false) b"),
    ]));
}

#[test]
fn distinct_on() {
    let gives = |sql| (sql, Its, Its);
    run(check(&[
        gives("SELECT DISTINCT ON (cat) cat, id FROM items ORDER BY cat, id"),
        gives("SELECT DISTINCT ON (cat) cat, id FROM items ORDER BY cat DESC, id DESC"),
        gives("SELECT DISTINCT ON (cat) id FROM items ORDER BY cat, id"),
        gives("SELECT DISTINCT ON (cat) cat, id FROM items ORDER BY id DESC"),
        gives("SELECT DISTINCT ON (cat) name, price FROM items ORDER BY id LIMIT 2"),
        gives("SELECT DISTINCT ON (id % 2) id % 2 AS odd, id FROM items ORDER BY id % 2, id DESC"),
        gives("SELECT DISTINCT ON (cat) cat AS c, id AS i FROM items ORDER BY c, i DESC"),
        gives("SELECT DISTINCT ON (cat) cat, id FROM items ORDER BY 1, 2 DESC"),
        gives("SELECT DISTINCT ON (cat, id > 2) cat, id FROM items ORDER BY cat, id > 2, id"),
        gives("SELECT DISTINCT ON (cat) * FROM items ORDER BY cat, id"),
        gives("SELECT count(*) FROM (SELECT DISTINCT ON (cat) * FROM items) s"),
        gives(
            "SELECT * FROM (SELECT DISTINCT ON (cat) cat, id FROM items ORDER BY cat, id) s WHERE id > 1 ORDER BY id",
        ),
        gives(
            "SELECT DISTINCT ON (a.cat) a.cat, b.id FROM items a JOIN other.main.items b ON a.id = b.id ORDER BY a.cat, b.id",
        ),
        gives("SELECT DISTINCT ON (cat) cat, sum(price) FROM items GROUP BY cat, name ORDER BY cat, sum(price)"),
    ]));
}

#[test]
fn materialized_ctes() {
    let gives = |sql| (sql, Its, Its);
    run(check(&[
        gives("WITH m AS MATERIALIZED (SELECT id FROM items) SELECT * FROM m"),
        gives("WITH m AS MATERIALIZED (SELECT id FROM items) SELECT a.id, b.id FROM m a, m b"),
        gives("WITH m AS NOT MATERIALIZED (SELECT id FROM items) SELECT a.id, b.id FROM m a, m b"),
        gives("WITH m(n) AS MATERIALIZED (SELECT id FROM items) SELECT n + 1 FROM m WHERE n IN (SELECT max(n) FROM m)"),
        gives(
            "WITH a AS MATERIALIZED (SELECT id FROM items), b AS MATERIALIZED (SELECT id + 1 AS id FROM a) SELECT * FROM a JOIN b USING (id)",
        ),
        gives(
            "WITH m AS MATERIALIZED (WITH n AS (SELECT id FROM items) SELECT * FROM n WHERE id > 1) SELECT count(*) FROM m",
        ),
        gives("WITH m AS MATERIALIZED (VALUES (1), (2)) SELECT count(*) FROM m"),
        gives("SELECT 1 AS materialized"),
    ]));
}

#[test]
fn samples() {
    let gives = |sql| (sql, Its, Its);
    let fails = |sql, says| (sql, Refused(says), Refused(says));
    run(check(&[
        gives("SELECT count(*) FROM items TABLESAMPLE 0 PERCENT"),
        gives("SELECT * FROM items TABLESAMPLE 100 PERCENT"),
        gives("SELECT * FROM items x TABLESAMPLE bernoulli(100%) WHERE x.id > 1"),
        gives("SELECT count(*) FROM items TABLESAMPLE reservoir(2 ROWS)"),
        gives("SELECT count(*) FROM items TABLESAMPLE (2 ROWS)"),
        gives("SELECT count(*) FROM items USING SAMPLE 2 ROWS"),
        gives("SELECT count(*) FROM items USING SAMPLE 2"),
        gives("SELECT count(*) FROM items USING SAMPLE 100% (bernoulli)"),
        gives("SELECT * FROM items USING SAMPLE 100 PERCENT (system, 42)"),
        gives("SELECT count(*) FROM items USING SAMPLE reservoir(50 PERCENT) REPEATABLE (7)"),
        gives("SELECT count(*) FROM (SELECT * FROM items USING SAMPLE 1 ROWS) s"),
        gives("SELECT count(*) FROM (SELECT id FROM items USING SAMPLE 3 ROWS) a JOIN items b USING (id)"),
        gives("SELECT count(*) FROM items a, items b USING SAMPLE 5 ROWS"),
        gives("SELECT a.id FROM items a JOIN items b ON a.id = b.id USING SAMPLE 100 PERCENT"),
        gives("SELECT * FROM items a JOIN items b USING (id) USING SAMPLE 100 PERCENT"),
        gives(
            "SELECT cat, count(*) FROM items WHERE id > 1 GROUP BY cat USING SAMPLE 100 PERCENT ORDER BY cat LIMIT 2",
        ),
        gives("SELECT count(*) FROM items a TABLESAMPLE 2 ROWS, items b TABLESAMPLE 3 ROWS"),
        gives("SELECT count(*) FROM (SELECT * FROM items) s TABLESAMPLE 2 ROWS"),
        gives("SELECT count(*) FROM range(100) USING SAMPLE 7 ROWS"),
        gives("SELECT id FROM items WHERE id IS NOT DISTINCT FROM 1 USING SAMPLE 100%"),
        gives("SELECT count(*) FROM items UNION ALL SELECT count(*) FROM items USING SAMPLE 1 ROWS"),
        gives("WITH s AS (SELECT id FROM items USING SAMPLE 2 ROWS) SELECT count(*) FROM s a JOIN s b USING (id)"),
        fails("SELECT * FROM items SAMPLE (10)", "sample"),
    ]));
    run(async {
        let mut client = joined(&serving([]), &[]).await;
        for sql in [
            "SELECT * FROM range(9) USING SAMPLE bernoulli(2 ROWS)",
            "SELECT * FROM range(9) USING SAMPLE 101 PERCENT",
            "SELECT * FROM range(9) USING SAMPLE other(10 PERCENT)",
            "SELECT * FROM range(9) USING SAMPLE",
            "SELECT 1 USING SAMPLE 2",
        ] {
            ask(&mut client, (0, 1), OP_QUERY, sql);
            assert!(answer(&mut client, (0, 1)).await.is_err(), "{sql}");
        }
    });
}

#[test]
fn as_of_joins() {
    const EVENTS: &str = "(VALUES (1, 'a'), (5, 'a'), (9, 'b'), (NULL, 'a'), (5, NULL), (3, 'c')) e(t, k)";
    const PRICES: &str = "(VALUES (0, 'a', 1.5), (4, 'a', 2.5), (8, 'b', 3.5), (99, 'z', 4.5), (2, NULL, 5.5), (NULL, 'a', 6.5)) p(t, k, p)";
    let mut all: Vec<String> = Vec::new();
    for kind in ["", "INNER", "LEFT", "LEFT OUTER", "RIGHT", "FULL"] {
        all.push(format!("SELECT e.*, p.* FROM {EVENTS} ASOF {kind} JOIN {PRICES} ON e.k = p.k AND e.t >= p.t"));
        all.push(format!("SELECT * FROM {EVENTS} ASOF {kind} JOIN {PRICES} USING (k, t)"));
    }
    for kind in ["SEMI", "ANTI"] {
        all.push(format!("SELECT e.* FROM {EVENTS} ASOF {kind} JOIN {PRICES} ON e.k = p.k AND e.t >= p.t"));
    }
    for on in [
        "e.t > p.t",
        "e.t <= p.t",
        "e.t < p.t",
        "p.t <= e.t AND p.k = e.k",
        "e.k IS NOT DISTINCT FROM p.k AND e.t >= p.t",
    ] {
        all.push(format!("SELECT e.t, e.k, p.t, p.k FROM {EVENTS} ASOF JOIN {PRICES} ON {on}"));
    }
    all.push(format!(
        "SELECT e.t, p.p FROM {EVENTS} ASOF LEFT JOIN {PRICES} ON e.k = p.k AND e.t >= p.t AND e.t + p.p < 7"
    ));
    all.push(format!(
        "SELECT e.t, p FROM {EVENTS} ASOF JOIN {PRICES} ON e.k = p.k AND e.t::DOUBLE >= p.p WHERE e.t > 2"
    ));
    all.push("SELECT a.id, b.id FROM items a ASOF JOIN items b ON a.cat = b.cat AND a.price > b.price".to_owned());
    all.push("SELECT a.id, b.id FROM items a ASOF LEFT JOIN other.main.items b ON a.price > b.price".to_owned());
    all.push("SELECT a.id, c.id FROM items a JOIN items b ON a.id = b.id ASOF JOIN items c ON a.id > c.id JOIN items d ON d.id = c.id".to_owned());
    run(check(&all.iter().map(|sql| (&**sql, Its, Its)).collect::<Vec<_>>()));
    run(async {
        let mut client = joined(&serving([]), &[]).await;
        for (sql, says) in [
            ("SELECT * FROM range(2) a(x) ASOF JOIN range(2) b(y) ON x = y", "compares nothing"),
            ("SELECT * FROM range(2) a(x) ASOF JOIN range(2) b(y)", "ON"),
            ("SELECT * FROM range(2) a(x) GLOBAL JOIN range(2) b(y) ON x = y", "GLOBAL"),
        ] {
            ask(&mut client, (0, 1), OP_QUERY, sql);
            let (_, message) = answer(&mut client, (0, 1)).await.map(|_| ()).unwrap_err();
            assert!(message.contains(says), "{sql}: {message}");
        }
    });
}

#[test]
fn nulls_of_no_type() {
    let gives = |sql| (sql, Its, Its);
    run(check(&[
        gives("SELECT id, NULL AS x FROM items"),
        gives("SELECT NULL FROM items"),
        gives("SELECT count(*), NULL AS x FROM items"),
        gives("SELECT id + NULL, NULL + 1, -id * NULL FROM items"),
        gives("SELECT x + 1, x || 'q' FROM (SELECT NULL AS x FROM items) s"),
        gives("SELECT id FROM items UNION ALL SELECT NULL"),
        gives("SELECT NULL AS id UNION ALL SELECT id FROM items"),
        gives("SELECT price, id FROM items UNION ALL SELECT NULL, NULL"),
        gives("SELECT NULL AS x UNION ALL SELECT NULL"),
        gives("SELECT id FROM items WHERE id = NULL OR name = NULL OR id = 1"),
        gives("SELECT id FROM items WHERE id IN (1, NULL)"),
        gives("SELECT id FROM items WHERE NULL"),
        gives("SELECT coalesce(NULL, id), coalesce(NULL, name), coalesce(NULL, NULL) FROM items"),
        gives("SELECT CASE WHEN id = 1 THEN NULL ELSE id END, CASE WHEN id = 1 THEN NULL END FROM items"),
        gives("SELECT * FROM (VALUES (1, NULL), (2, NULL)) v"),
        gives("SELECT * FROM (VALUES (NULL, 1), (2, NULL)) v"),
        gives("SELECT DISTINCT NULL AS x FROM items"),
        gives("SELECT x, count(*) FROM (SELECT NULL AS x FROM items) s GROUP BY x"),
        gives("SELECT a.id, b.x FROM items a LEFT JOIN (SELECT id, NULL AS x FROM items) b ON a.id = b.id"),
        gives("SELECT id, NULL AS x FROM items ORDER BY x, id LIMIT 2"),
        gives("SELECT unnest([1, NULL]) AS n"),
        gives("SELECT max(x), count(x) FROM (SELECT NULL AS x FROM items) s"),
    ]));
}

/// A cast is no part of the name DataFusion gives an expression.
#[test]
fn casts_beside_what_they_cast() {
    let gives = |sql| (sql, Its, Its);
    run(check(&[
        gives("SELECT id, CAST(id AS DOUBLE) FROM items"),
        gives("SELECT id, id::DOUBLE, id::VARCHAR, TRY_CAST(id AS INTEGER) FROM items"),
        gives("SELECT CAST(id AS DOUBLE), CAST(id AS DOUBLE) FROM items"),
        gives("SELECT upper(name), upper(CAST(name AS VARCHAR)) FROM items"),
        gives("SELECT sum(id) AS a, sum(CAST(id AS DOUBLE)) AS b FROM items"),
        gives("SELECT sum(id) / sum(id::DOUBLE) FROM items"),
        gives("SELECT cat, sum(id), sum(id::DOUBLE), count(*) FROM items GROUP BY cat HAVING sum(id::DOUBLE) > 1"),
        gives("SELECT id, id::DOUBLE, count(*) FROM items GROUP BY id, CAST(id AS DOUBLE)"),
        gives("SELECT items.id::DOUBLE, count(*) FROM items GROUP BY CAST(id AS DOUBLE)"),
        gives("SELECT id::VARCHAR, count(*) FROM items GROUP BY 1"),
        gives("SELECT * FROM (SELECT id, id::DOUBLE FROM items) s"),
        gives("WITH c AS (SELECT id, id::DOUBLE FROM items) SELECT * FROM c"),
        gives("SELECT id, id::DOUBLE FROM items UNION ALL SELECT id, id::DOUBLE FROM items"),
        gives("SELECT DISTINCT cat, cat::VARCHAR FROM items"),
        gives("SELECT id, id::DOUBLE FROM items ORDER BY id::DOUBLE DESC LIMIT 2"),
        gives("SELECT id FROM items ORDER BY id::VARCHAR DESC"),
        gives("SELECT id, sum(id) OVER (ORDER BY id), sum(id::DOUBLE) OVER (ORDER BY id::DOUBLE) FROM items"),
        gives("SELECT id, row_number() OVER (PARTITION BY cat::VARCHAR ORDER BY id::DOUBLE) FROM items"),
        gives("SELECT a.id, b.id::DOUBLE FROM items a JOIN items b ON a.id::DOUBLE = b.id::DOUBLE"),
        gives("SELECT a.id::DOUBLE, b.id::DOUBLE FROM items a JOIN other.main.items b ON a.id = b.id + 1"),
        gives("SELECT id, id::DOUBLE FROM items a JOIN (SELECT id, id::VARCHAR FROM items) b USING (id)"),
        gives("SELECT id FROM items WHERE id::DOUBLE IN (SELECT id::DOUBLE FROM items WHERE id > 2)"),
        gives("SELECT (SELECT max(id::DOUBLE) FROM items), (SELECT max(id) FROM items)"),
        gives("SELECT id, (id + 1)::DOUBLE, id + 1::DOUBLE FROM items"),
        gives("SELECT CASE WHEN id::DOUBLE > 2 THEN id::VARCHAR ELSE 'q' END, id::VARCHAR FROM items"),
        gives("SELECT * FROM (VALUES (1, 1::DOUBLE), (2, 2::DOUBLE)) v"),
        gives("SELECT unnest(range(1::BIGINT, 3::BIGINT)) AS n"),
        gives("SELECT 1, 1::DOUBLE, '1'::INTEGER"),
    ]));
}

#[test]
fn series() {
    const ONE: &str = "n6k-fusion serves unnest only of one";
    let refused = |sql, says| (sql, Refused(says), Refused(says));
    let gives = |sql| (sql, Its, Its);
    run(check(&[
        gives("SELECT unnest(generate_series(1, 3)) AS n"),
        gives("SELECT unnest(generate_series(3, 3)) AS n"),
        gives("SELECT unnest(generate_series(3, 1)) AS n"),
        gives("SELECT unnest(generate_series(-2, 2)) AS n"),
        gives("SELECT unnest(range(1, 3)) AS n"),
        gives("SELECT unnest(range(1, 1)) AS n"),
        gives("SELECT unnest(generate_series(1, NULL)) AS n"),
        gives("SELECT unnest(generate_series(9223372036854775806, 9223372036854775807)) AS n"),
        gives("SELECT unnest(generate_series(1, (SELECT max(id) FROM items))) AS n"),
        gives("SELECT id, unnest(generate_series(id, 5)) AS n, name FROM items"),
        gives("SELECT name, unnest(range(2, id)) + 1 AS n FROM items WHERE id > 3"),
        gives("SELECT i.name FROM (SELECT unnest(generate_series(2, 3)) AS n) s JOIN other.main.items i ON i.id = s.n"),
        refused("SELECT unnest(generate_series(-9223372036854775807, 9223372036854775807))", "more than 1000000 rows"),
        refused("SELECT unnest(generate_series(1, 200000 * id)) AS n FROM items", "more than 1000000 rows"),
        refused("SELECT unnest(generate_series(1, 2)) AS a, unnest(range(1, 5)) AS b", ONE),
    ]));
}

#[test]
fn series_of_one_argument_or_with_a_step() {
    let gives = |sql| (sql, Its, Its);
    run(check(&[
        gives("SELECT unnest(range(3)) AS n"),
        gives("SELECT unnest(generate_series(3)) AS n"),
        gives("SELECT unnest(range(-3)) AS n"),
        gives("SELECT unnest(range(NULL)) AS n"),
        gives("SELECT unnest(generate_series(1, 9, 2)) AS n"),
        gives("SELECT unnest(range(1, 9, 2)) AS n"),
        gives("SELECT unnest(range(1, 8, 2)) AS n"),
        gives("SELECT unnest(range(5, 1, -2)) AS n"),
        gives("SELECT unnest(generate_series(5, 1, -2)) AS n"),
        gives("SELECT unnest(generate_series(5, 1, -3)) AS n"),
        gives("SELECT unnest(range(1, 5, -1)) AS n"),
        gives("SELECT unnest(range(1, 5, 0)) AS n"),
        gives("SELECT unnest(range(1, 5, NULL)) AS n"),
        gives("SELECT unnest(range(9223372036854775806, 9223372036854775807, 5)) AS n"),
        gives("SELECT unnest(generate_series(-9223372036854775807, 9223372036854775807, 9223372036854775807)) AS n"),
        gives("SELECT id, unnest(range(0, 9, id)) AS n FROM items"),
    ]));
}

#[test]
fn series_as_tables() {
    let gives = |sql| (sql, Its, Its);
    run(async {
        check_named(&[
            "SELECT * FROM range(3)",
            "SELECT * FROM RANGE(1, 4)",
            "SELECT * FROM generate_series(1, 3)",
            "SELECT * FROM generate_series(5, 1, -2)",
            "SELECT * FROM range(3) t",
            "SELECT * FROM range(3) t(n)",
            "SELECT * FROM range(3) AS \"T\"",
            "SELECT range FROM range(3) ORDER BY range DESC",
            "SELECT range FROM range(3) t ORDER BY range DESC",
            "SELECT t.range FROM range(3) t",
            "SELECT range.range FROM range(3)",
            "SELECT t FROM range(3) t WHERE t > 0",
            "SELECT t.t FROM range(3) t",
            "SELECT i.name, r.range FROM items i JOIN range(9) r ON r.range = i.id",
            "SELECT i.name, r FROM items i JOIN range(9) r ON r = i.id",
            "SELECT * FROM range(2) a, range(2) b",
            "SELECT range + 1 AS n FROM range(3) t GROUP BY range",
            "SELECT * FROM unnest([1, 2])",
            "SELECT * FROM unnest([1, 2]) t",
            "SELECT * FROM unnest([1, 2]) t(x)",
            "SELECT unnest FROM unnest([1, 2]) t",
            "WITH g AS (SELECT * FROM range(3) t(n)) SELECT n * 2 AS m FROM g",
        ])
        .await;
        check(&[
            gives("SELECT count(*) FROM range(3)"),
            gives("SELECT name FROM items WHERE id IN (SELECT range FROM range(3) t)"),
            gives("SELECT * FROM range((SELECT max(id) FROM items))"),
            gives("SELECT range FROM range(2) t UNION ALL SELECT r.range FROM range(2) r"),
            gives("SELECT (SELECT max(id) FROM items) AS m, range FROM range(2) t"),
        ])
        .await;
    });
}

#[test]
fn lists() {
    const ONE: &str = "n6k-fusion serves unnest only of one";
    let gives = |sql| (sql, Its, Its);
    run(check(&[
        gives("SELECT unnest([1, 2]) AS n"),
        gives("SELECT unnest([1, NULL]) AS n"),
        gives("SELECT unnest(['a', 'b']) AS s"),
        gives("SELECT unnest([1, 2]) + 1 AS n"),
        gives("SELECT unnest([id, 7]) AS n, name FROM items"),
        gives("SELECT unnest([1, 2]) AS a, unnest([3]) AS b"),
        gives("SELECT max(n) FROM (SELECT unnest([id, 7]) AS n FROM items WHERE id < 3)"),
        gives("SELECT i.name FROM (SELECT unnest([2, 3]) AS n) s JOIN other.main.items i ON i.id = s.n"),
        gives("SELECT unnest(CAST(NULL AS INTEGER[])) AS n"),
        ("SELECT unnest({'a': 1})", Refused(ONE), Refused(ONE)),
    ]));
}

/// Without DuckDB beside it, which first writes such a list out as text.
#[test]
fn series_as_long_as_may_be() {
    run(async {
        let all = serving([("db", open_to_all(Memory::new(&held())))]);
        let mut client = joined(&all, &["db"]).await;
        let counted =
            |to: usize| format!("SELECT count(*), max(n) FROM (SELECT unnest(generate_series(1, {to})) AS n)");
        let rows = asking::query(&mut client, &counted(1_000_000)).await;
        assert_eq!(texts(&rows), [[Some("1000000".to_owned()), Some("1000000".to_owned())]]);
        let (_, message) = asking::refused(&mut client, OP_QUERY, &counted(1_000_001)).await;
        assert!(message.contains("more than 1000000 rows"), "{message}");
    });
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
            Its,
            Its,
        ),
    ]));
}

#[test]
fn operators() {
    run(check(&[
        ("SELECT id / 2 FROM items", Its, Its),
        ("SELECT price / 2 FROM items", Its, Its),
        ("SELECT price / id FROM items", Its, Its),
        ("SELECT price / 0 FROM items", Its, Its),
        ("SELECT id / 0, id / NULL FROM items", Its, Its),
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
        ("SELECT 7 / 2", Its, Its),
        ("SELECT id FROM items WHERE name LIKE 'F_'", Its, Its),
        ("SELECT id FROM items ORDER BY price DESC LIMIT 1", Its, Its),
        ("SELECT id FROM items ORDER BY price, id", Its, Its),
        ("SELECT id FROM items ORDER BY price DESC, id", Its, Its),
        ("SELECT id, row_number() OVER (ORDER BY price DESC, id) FROM items", Its, Its),
    ]));
}

#[test]
fn powers() {
    let gives = |sql| (sql, Its, Its);
    run(check(&[
        gives("SELECT id ^ 2 FROM items"),
        gives("SELECT 2 * id ^ 2 FROM items"),
        gives("SELECT id ^ 2 * 2 FROM items"),
        gives("SELECT 2 ^ 3 ^ 2"),
        gives("SELECT -id ^ 2 FROM items"),
        gives("SELECT 10 - id ^ 2 + 1 FROM items"),
        gives("SELECT -3 * 2 ^ 2 * 2 - 1"),
        gives("SELECT 2 * 3 ^ 2 / 4 ^ 1 % 5"),
        gives("SELECT (2 * 3) ^ 2"),
        gives("SELECT 2 ^ (1 + 2)"),
        gives("SELECT 2 ^ 0.5"),
        gives("SELECT 2 ^ 70"),
        gives("SELECT 2 ^ NULL"),
        gives("SELECT 2 ^ 2::INTEGER"),
        gives("SELECT price ^ id FROM items"),
        gives("SELECT 2 ^ 2 = 4 AND NOT 3 ^ 2 = 8"),
        gives("SELECT id FROM items WHERE id ^ 2 > 5 ORDER BY id ^ 2 DESC"),
        gives("SELECT sum(id ^ 2) FROM items GROUP BY cat"),
    ]));
}

#[test]
fn whole_division() {
    let gives = |sql| (sql, Its, Its);
    let fails = |sql| (sql, Refused("ivi"), Refused("ivi"));
    run(check(&[
        gives("SELECT 7 // 2, -7 // 2, 7 // -2, -7 // -2"),
        gives("SELECT id // 2 FROM items"),
        gives("SELECT 7 // id FROM items"),
        gives("SELECT 7 // 2 * 3, 7 * 3 // 2, 7 // 2 / 2, 1 + 7 // 2, 7 % 4 // 2"),
        gives("SELECT 7 // 2 ^ 1"),
        gives("SELECT CAST(id AS TINYINT) // CAST(2 AS INTEGER) FROM items"),
        gives("SELECT NULL // 2, 2 // NULL"),
        gives("SELECT 7.5 // 2, 7 // 2.0, price // 2 FROM items"),
        gives("SELECT sum(id) // 2, count(*) // 2 FROM items"),
        gives("SELECT id // 2 AS half, count(*) FROM items GROUP BY id // 2"),
        gives("SELECT name FROM items WHERE id // 2 = 1"),
        gives("SELECT 9007199254740993 // 1"),
        fails("SELECT 7 // 0"),
        fails("SELECT id // 0 FROM items"),
        fails("SELECT price // 0 FROM items"),
        ("SELECT (-9223372036854775807 - 1) // -1", Refused("verflow"), Refused("verflow")),
    ]));
}

const MOMENTS: &str = "(VALUES (1, TIMESTAMP '2024-02-29 00:00:00'), (2, TIMESTAMP '1969-12-31 23:59:59.5'), \
    (3, TIMESTAMP '2023-01-01 12:34:56.789012'), (4, TIMESTAMP '2024-12-30 13:00:00.000001'), (5, NULL), \
    (6, TIMESTAMP '2021-01-03 11:59:59'), (7, TIMESTAMP '2020-12-31 21:00:00')) v(i, t)";
const DAYS: &str = "(VALUES (1, DATE '0044-03-15'), (2, DATE '1582-10-15'), (3, DATE '1900-03-01'), \
    (4, DATE '2000-02-29'), (5, DATE '1999-12-31'), (6, DATE '2016-01-03'), (7, DATE '2015-12-31'), (8, NULL)) v(i, t)";

#[test]
fn parts_of_moments() {
    const PARTS: [&str; 10] =
        ["year", "month", "day", "hour", "minute", "second", "quarter", "week", "dayofweek", "dayofyear"];
    let mut all: Vec<String> =
        PARTS.iter().flat_map(|part| [MOMENTS, DAYS].map(|of| format!("SELECT i, {part}(t) FROM {of}"))).collect();
    all.push(format!("SELECT year(t) AS y, count(*) FROM {MOMENTS} GROUP BY year(t)"));
    run(check(&all.iter().map(|sql| (&**sql, Its, Its)).collect::<Vec<_>>()));
}

#[test]
fn moments_as_text() {
    let mut all = Vec::new();
    for code in "abcdfghjmnpuwxyzABGHIMSTUVWXYZ".chars() {
        all.extend([MOMENTS, DAYS].map(|of| format!("SELECT i, strftime(t, '<%{code}>') FROM {of}")));
    }
    for code in "dmyHIMSj".chars() {
        all.push(format!("SELECT i, strftime(t, '%-{code}') FROM {MOMENTS}"));
    }
    all.push(format!("SELECT i, strftime(t, 'é%Y/%m %% %d') FROM {MOMENTS}"));
    all.push("SELECT strftime(DATE '2024-01-01', NULL)".to_owned());
    run(check(&all.iter().map(|sql| (&**sql, Its, Its)).collect::<Vec<_>>()));
    run(async {
        let mut client = joined(&serving([]), &[]).await;
        for (format, says) in [("%e", "%e"), ("%-Y", "%-Y"), ("a%", "%"), ("", "empty")] {
            ask(&mut client, (0, 1), OP_QUERY, &format!("SELECT strftime(DATE '2024-01-01', '{format}')"));
            let (_, message) = answer(&mut client, (0, 1)).await.map(|_| ()).unwrap_err();
            assert!(message.contains(says), "{format}: {message}");
        }
    });
}

#[test]
fn matches_of_a_regex() {
    let of = |value: &str, regex: &str| format!("SELECT regexp_matches({value}, '{regex}')");
    let mut all: Vec<String> = [
        ("chr(1637)", "\\d"),
        ("'é'", "\\w"),
        ("'é'", "\\W"),
        ("'é'", "[\\w]"),
        ("'é'", "[^\\w]"),
        ("'7'", "[\\d]"),
        ("'a\u{a0}b'", "\\s"),
        ("chr(11)", "\\s"),
        ("'éa'", "\\ba"),
        ("'éa'", "\\Ba"),
        ("'a' || chr(10) || 'b'", "a.b"),
        ("'a' || chr(10) || 'b'", "(?s)a.b"),
        ("'a' || chr(10) || 'b'", "a$"),
        ("'a' || chr(10) || 'b'", "(?m)a$"),
        ("'a' || chr(10) || 'b'", "^b"),
        ("'É'", "(?i)é"),
        ("'&'", "[a&&b]"),
        ("'b'", "[a-c--b]"),
        ("','", "[a-c--b]"),
        ("'.'", "[a-c--b]"),
        ("'~'", "[a~~b]"),
        ("'['", "[[]"),
        ("']'", "[]a]"),
        ("'a'", "[[:alpha:]]"),
        ("'a'", "[[:^alpha:]]"),
        ("'a'", ""),
        ("'a{,2}'", "a{,2}"),
        ("'aa'", "^a{,2}$"),
        ("'aa'", "^a{2}$"),
        ("'aaa'", "^a{2,}$"),
        ("'a.b'", "\\Qa.b\\E"),
        ("'axb'", "\\Qa.b\\E"),
        ("'<a'", "\\<a"),
        ("'2024-01-01'", "^\\d{4}-\\d{2}"),
        ("'foo@bar.com'", "^[\\w.]+@[\\w.]+\\.(com|org)$"),
        ("NULL", "a"),
    ]
    .iter()
    .map(|(value, regex)| of(value, regex))
    .collect();
    all.push("SELECT regexp_matches('a', NULL)".to_owned());
    all.push("SELECT id FROM items WHERE regexp_matches(name, '^[a-c]')".to_owned());
    all.push("SELECT id, regexp_matches(name, cat), regexp_matches(cat, name) FROM items".to_owned());
    run(check(&all.iter().map(|sql| (&**sql, Its, Its)).collect::<Vec<_>>()));
    run(async {
        let mut client = joined(&serving([]), &[]).await;
        for regex in ["(", "(?x)a b", "a{1001}", "[[:nope:]]", "(?u:a)", "[+--]"] {
            ask(&mut client, (0, 1), OP_QUERY, &of("'a'", regex));
            assert!(answer(&mut client, (0, 1)).await.is_err(), "{regex}");
        }
    });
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
            "UPDATE items SET \"price\" = NULL WHERE \"id\" = 3",
            "INSERT INTO items (id, name, price) VALUES (10, NULL, NULL)",
            "INSERT INTO items (id, name, price) SELECT id + 20, NULL, NULL FROM items",
            "UPDATE items SET \"price\" = id // 2 WHERE id ^ 2 = 9",
            "DELETE FROM items WHERE id // 2 = 1",
            "UPDATE items SET \"price\" = id::DOUBLE, \"name\" = id::VARCHAR WHERE id::VARCHAR = '3'",
            "INSERT INTO items (id, price) SELECT id + 10, id::DOUBLE FROM items WHERE id::DOUBLE < 3",
            "INSERT INTO items (id, price) VALUES ('11'::BIGINT, 2::DOUBLE)",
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
