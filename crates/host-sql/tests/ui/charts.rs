//! What charts and tables of `ui` send.

use super::*;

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
