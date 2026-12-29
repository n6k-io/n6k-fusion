//! Joins, and the names of their columns.

use super::*;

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
