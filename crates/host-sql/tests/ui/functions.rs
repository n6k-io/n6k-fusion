//! Functions and operators.

use super::*;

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

#[test]
fn filters_without_where() {
    let gives = |sql| (sql, Its, Its);
    run(check(&[
        gives("SELECT count(*) FILTER (id > 2) FROM items"),
        gives("SELECT cat, sum(price) FILTER (name = 'a') FROM items GROUP BY cat"),
        gives("SELECT cat FROM items GROUP BY cat HAVING count(*) FILTER (id > 2) > 1"),
        gives("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY price) FILTER (id > 2) FROM items"),
        gives("SELECT 1 IS DISTINCT FROM sum(id) FILTER (id > 1) FROM items"),
        gives("SELECT extract(year FROM max(DATE '2024-02-29') FILTER (id > 1)) FROM items"),
        gives("SELECT count(*) FILTER (flag) FROM (SELECT id > 2 AS flag FROM items) t"),
        gives("SELECT count(*) FILTER (true), count(*) FILTER (false), count(*) FILTER (null) FROM items"),
        gives("SELECT count(DISTINCT cat) FILTER (id > 2) FROM items"),
        gives("SELECT sum(id) /* a */ FILTER /* b */ ( -- c\n id > 2) FROM items"),
    ]));
}

/// Each gives `id` too, to tell a value on another row.
#[test]
fn filters_over_a_window() {
    let mut all = Vec::new();
    for of in ["count(*)", "count(name)", "sum(id)", "sum(price)", "avg(price)", "min(cat)", "max(price)"] {
        for over in [
            "()",
            "(ORDER BY id)",
            "(PARTITION BY cat ORDER BY id)",
            "(ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)",
        ] {
            for when in ["id > 2", "WHERE price > 1", "false"] {
                all.push(format!("SELECT id, {of} FILTER ({when}) OVER {over} FROM items"));
            }
        }
    }
    for of in [
        "median(price)",
        "stddev(price)",
        "stddev_pop(price)",
        "var_samp(price)",
        "var_pop(price)",
        "covar_pop(id, price)",
        "covar_samp(id, price)",
        "bit_and(id)",
        "bit_or(id)",
        "bit_xor(id)",
        "bool_and(id > 3)",
        "bool_or(id > 3)",
        "string_agg(name, ',')",
        "count(DISTINCT cat)",
    ] {
        all.push(format!("SELECT id, {of} OVER (ORDER BY id) FROM items"));
        all.push(format!("SELECT id, {of} FILTER (id > 2) OVER (ORDER BY id) FROM items"));
    }
    all.extend(
        [
            "SELECT id, corr(id, price) FILTER (id > 2) OVER () FROM items",
            "SELECT id, count(*) FILTER (id > 2) OVER w, sum(id) OVER w FROM items WINDOW w AS (ORDER BY id)",
            "SELECT id, sum(id) FILTER (id > 2) OVER (ORDER BY id) + 1 AS n FROM items ORDER BY n, id",
            "SELECT id FROM (SELECT id, count(*) FILTER (cat = 'x') OVER (ORDER BY id) AS n FROM items) t WHERE n > 1",
            "SELECT cat, sum(count(*)) FILTER (cat <> 'x') OVER (ORDER BY cat) FROM items GROUP BY cat",
        ]
        .map(str::to_owned),
    );
    let mut statements: Vec<_> = all.iter().map(|sql| (&**sql, Its, Its)).collect();
    let no = Refused("Window functions with FILTER are not supported");
    statements.push(("SELECT id, array_agg(name) FILTER (id > 2) OVER () FROM items", no, no));
    run(check(&statements));
}

#[test]
fn tables_called_filter() {
    run(check_named(&[
        "SELECT * FROM items, range(1) filter (a)",
        "SELECT filter.a FROM items, range(1) filter (a)",
        "SELECT * FROM items, range(1) filter (\"A a\")",
        "SELECT * FROM (range(2) filter (a) JOIN items ON true)",
        "SELECT * FROM items, range(1) filter (date)",
        "SELECT * FROM items, range(1) filter ('a')",
        "SELECT * FROM items, range(1) AS filter (a)",
        "SELECT * FROM items, (SELECT 1, 2) filter (a, b)",
        "SELECT * FROM items, (SELECT 1, 2) filter ('a', 'b')",
        "SELECT * FROM (SELECT 1) filter (a)",
    ]));
}

/// Those of the DuckDB that is linked here, so that one with more is seen.
#[test]
fn every_function_of_duckdbs_is_listed() {
    let listed: Vec<&str> = include_str!("../../src/dialect/duckdb/duckdb_functions.txt").lines().collect();
    let db = duckdb();
    let connection = db.connection().unwrap();
    let mut names = connection
        .prepare(
            "SELECT DISTINCT lower(function_name) FROM duckdb_functions()
             WHERE regexp_full_match(function_name, '[A-Za-z][A-Za-z0-9_]*')",
        )
        .unwrap();
    let names = names.query_map([], |row| row.get::<_, String>(0)).unwrap();
    let missing: Vec<String> = names.map(Result::unwrap).filter(|name| !listed.contains(&&**name)).collect();
    assert!(missing.is_empty(), "{missing:?}");
}

#[test]
fn functions_that_are_not_duckdbs() {
    const NONE: &str = "Function with name to_char does not exist!";
    run(check(&[("SELECT to_char(DATE '2024-02-29', '%Y-%m')", Refused(NONE), Refused(NONE))]));
}

#[test]
fn names_of_any_case() {
    run(check_named(&[
        "SELECT id AS MyCol, NAME AS Name, cat AS CAT FROM items",
        "SELECT ID, \"NAME\", items.Price FROM items",
        "SELECT * FROM range(1) t(Aa)",
        "SELECT aa, t.AA, \"aA\" FROM range(1) t(Aa)",
        "SELECT * FROM (SELECT 1, 2) t(Aa, Bb)",
        "SELECT mycol FROM (SELECT id AS MyCol FROM items) s WHERE MYCOL > 2",
        "SELECT mycol FROM (SELECT id AS \"MyCol\" FROM items) s",
        "WITH c(Aa) AS (SELECT id FROM items) SELECT * FROM c",
        "WITH c AS (SELECT id AS Aa FROM items) SELECT max(AA) AS M FROM c",
        "WITH c AS (SELECT id AS Aa, cat AS Bb FROM items) SELECT c.bB, count(*) AS N FROM c GROUP BY BB HAVING n > 1",
        "SELECT id AS Aa FROM items UNION ALL SELECT 2 AS Bb",
        "SELECT id AS Aa FROM items ORDER BY aa",
        "SELECT *, id AS Aa FROM items",
        "SELECT * FROM (VALUES (1)) v(Aa)",
        "SELECT * FROM range(1) Tt",
        "SELECT Tt FROM range(1) Tt",
        "SELECT * FROM (SELECT 1 AS Aa, 2 AS b) a JOIN (SELECT 1 AS AA, 3 AS c) b USING (aa)",
        "SELECT * EXCLUDE (AA) FROM (SELECT 1 AS Aa, 2 AS Bb) t",
        "SELECT i.ID, j.Id AS Other FROM items I JOIN other.main.items J ON i.Id = J.iD",
    ]));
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
