//! Series of numbers and moments.

use super::*;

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
