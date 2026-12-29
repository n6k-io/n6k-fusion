//! Casts, and values of no type.

use super::*;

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
