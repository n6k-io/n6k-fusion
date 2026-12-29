//! Which rows a query gives, and in what order.

use super::*;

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
