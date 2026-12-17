"""The captured read queries: same rows as pykit's DuckDB server, and the whole query runs on the server."""

import math

import duckdb
import pyarrow as pa
import pytest
from helpers import run_within
from n6k_fusion import PythonDatabase

ITEMS = pa.table(
    {
        "id": pa.array([1, 2, 3, 4], pa.int64()),
        "name": ["a", "b", "c", "d"],
        "price": [1.5, 2.0, 3.25, 10.0],
        "cat": ["x", "y", "x", "y"],
    }
)
ORDERS = pa.table(
    {
        "oid": pa.array([10, 11, 12], pa.int64()),
        "item_id": pa.array([1, 3, 3], pa.int64()),
        "qty": pa.array([2, 1, 5], pa.int64()),
    }
)

# Rows as pykit's DuckDB server returned them, sorted by repr.
QUERIES = {
    "scan": (
        "SELECT * FROM db.main.items",
        [(1, "a", 1.5, "x"), (2, "b", 2.0, "y"), (3, "c", 3.25, "x"), (4, "d", 10.0, "y")],
    ),
    "project_filter": (
        "SELECT name, price*2 AS p2 FROM db.main.items WHERE price > 2 AND cat = 'x'",
        [("c", 6.5)],
    ),
    "limit_sort": (
        "SELECT * FROM db.main.items ORDER BY price DESC LIMIT 2",
        [(3, "c", 3.25, "x"), (4, "d", 10.0, "y")],
    ),
    "agg": (
        "SELECT cat, count(*), sum(price), avg(price) FROM db.main.items GROUP BY cat",
        [("x", 2, 4.75, 2.375), ("y", 2, 12.0, 6.0)],
    ),
    "join": (
        "SELECT i.name, o.qty FROM db.main.items i JOIN db.main.orders o ON o.item_id = i.id",
        [("a", 2), ("c", 1), ("c", 5)],
    ),
    "in_like_case": (
        (
            "SELECT CASE WHEN price > 3 THEN 'hi' ELSE 'lo' END, upper(name) FROM db.main.items "
            "WHERE id IN (1,2) OR name LIKE 'c%'"
        ),
        [("hi", "C"), ("lo", "A"), ("lo", "B")],
    ),
    "window": (
        "SELECT id, row_number() OVER (PARTITION BY cat ORDER BY price) FROM db.main.items",
        [(1, 1), (2, 1), (3, 2), (4, 2)],
    ),
    "union": (
        "SELECT id FROM db.main.items UNION ALL SELECT oid FROM db.main.orders",
        [(1,), (10,), (11,), (12,), (2,), (3,), (4,)],
    ),
    "near_join": (
        "SELECT i.name, v.x FROM db.main.items i JOIN (VALUES (1,'one'),(2,'two')) v(id,x) USING (id)",
        [("a", "one"), ("b", "two")],
    ),
}


@pytest.fixture
def db(database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyConnection:
    database.table("main.items", lambda: ITEMS)
    database.table("main.orders", lambda: ORDERS)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    return client


@pytest.mark.parametrize("name", list(QUERIES))
def test_rows_match_duckdb(db: duckdb.DuckDBPyConnection, name: str) -> None:
    sql, expected = QUERIES[name]
    assert sorted(run_within(db, sql), key=repr) == expected


EDGES = pa.table(
    {
        "s": ["a\\b", "a%b", "straße", "ǆemal", "İstanbul", "", None],
        "x": pa.array([1.5, None, -0.0, 1e308, float("nan"), 2.0, 3.0], pa.float64()),
    }
)

# Each is answered by plain DuckDB over the same table, then through n6k-fusion.
EDGE_QUERIES = [
    "SELECT s, lower(s) FROM {t} WHERE s <> 'İstanbul'",
    "SELECT s, upper(s) FROM {t} WHERE s <> 'straße'",
    "SELECT s FROM {t} WHERE s LIKE 'a%'",
    "SELECT s FROM {t} WHERE s NOT LIKE '%a%'",
    "SELECT x * 2, x + x, x - 1, x / 0 FROM {t}",
    "SELECT count(*), count(s), count(x), sum(x), avg(x), min(x), max(x), min(s), max(s) FROM {t}",
]

# Accepted differences (docs/differences.md): (query, n6k-fusion's rows, DuckDB's rows).
KNOWN_DIFFERENCES = [
    ("SELECT upper(s) FROM {t} WHERE s = 'straße'", [("STRASSE",)], [("STRAẞE",)]),
    ("SELECT lower(s) FROM {t} WHERE s = 'İstanbul'", [("i̇stanbul",)], [("istanbul",)]),
    ("SELECT s FROM {t} WHERE s LIKE 'a\\%'", [], [("a\\b",)]),
    ("SELECT s FROM {t} WHERE s LIKE 'a\\b'", [], [("a\\b",)]),
]


@pytest.fixture
def edges(database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyConnection:
    database.table("main.edges", lambda: EDGES)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    return client


def local_duckdb(sql: str) -> list[tuple[object, ...]]:
    local = duckdb.connect()
    local.register("edges", EDGES)
    return local.execute(sql.format(t="edges")).fetchall()


@pytest.mark.parametrize("sql", EDGE_QUERIES)
def test_edges_match_local_duckdb(edges: duckdb.DuckDBPyConnection, sql: str) -> None:
    expected = normalized(local_duckdb(sql))
    assert normalized(run_within(edges, sql.format(t="db.main.edges"))) == expected


@pytest.mark.parametrize("sql, fusion, duck", KNOWN_DIFFERENCES)
def test_known_differences(
    edges: duckdb.DuckDBPyConnection,
    sql: str,
    fusion: list[tuple[object, ...]],
    duck: list[tuple[object, ...]],
) -> None:
    assert normalized(local_duckdb(sql)) == duck
    assert normalized(run_within(edges, sql.format(t="db.main.edges"))) == fusion
    assert "Crossing Remote" in explain(edges, sql.format(t="db.main.edges"))


def normalized(rows: list[tuple[object, ...]]) -> list[tuple[object, ...]]:
    """NaN compares unequal to itself; spell it so equal results compare equal."""
    spelled = [tuple("NaN" if isinstance(v, float) and math.isnan(v) else v for v in row) for row in rows]
    return sorted(spelled, key=repr)


def explain(db: duckdb.DuckDBPyConnection, sql: str) -> str:
    return "\n".join(row[1] for row in db.execute("EXPLAIN " + sql).fetchall()).strip()


@pytest.mark.parametrize("name", list(QUERIES))
def test_runs_entirely_on_server(db: duckdb.DuckDBPyConnection, name: str) -> None:
    plan = explain(db, QUERIES[name][0])
    assert plan.startswith("╭─ Crossing Remote"), plan


# What the client sends without asking whether the server has it
UNASKED = [
    "SELECT id FROM {t} WHERE price = 2 OR price <> 2 AND price < 3 OR price <= 3 AND price > 1 OR price >= 1",
    "SELECT id FROM {t} WHERE price IS DISTINCT FROM 2 AND name IS NOT DISTINCT FROM 'a'",
    "SELECT id FROM {t} WHERE NOT (name IS NULL) AND cat IS NOT NULL",
    "SELECT id FROM {t} WHERE id IN (1, 3) OR id NOT IN (1, 2, 3)",
    "SELECT id FROM {t} WHERE price BETWEEN 2 AND 4",
    "SELECT id FROM {t} WHERE price NOT BETWEEN 2 AND 4",
    "SELECT CASE WHEN id = 1 THEN 'one' WHEN id = 2 THEN 'two' ELSE name END FROM {t}",
    "SELECT coalesce(nullif(name, 'a'), cat) FROM {t}",
    "SELECT id::VARCHAR, id::INTEGER, TRY_CAST(name AS INTEGER) FROM {t}",
    "SELECT id, rank() OVER w, dense_rank() OVER w, percent_rank() OVER w, cume_dist() OVER w FROM {t} WINDOW w AS (PARTITION BY cat ORDER BY price)",
    "SELECT id, ntile(2) OVER w, lead(name) OVER w, lag(name) OVER w FROM {t} WINDOW w AS (ORDER BY id)",
    "SELECT id, first_value(name) OVER w, last_value(name) OVER w, nth_value(name, 2) OVER w FROM {t} WINDOW w AS (ORDER BY id)",
    "SELECT id, sum(price) OVER w, count(*) OVER w, min(name) OVER w FROM {t} WINDOW w AS (PARTITION BY cat ORDER BY id)",
    "SELECT DISTINCT ON (cat) cat, id FROM {t} ORDER BY cat, id",
    "SELECT id FROM {t} a WHERE EXISTS (SELECT 1 FROM {t} b WHERE b.id = a.id + 1)",
    "SELECT id FROM {t} WHERE price > (SELECT avg(price) FROM {t})",
    "SELECT count(DISTINCT cat), sum(price) FILTER (WHERE id > 1) FROM {t}",
    "SELECT cat, name, count(*) FROM {t} GROUP BY ROLLUP (cat, name)",
    "SELECT sqrt(price), repeat(name, 3), sum(id) OVER (), -id, id % 2, name || cat FROM {t}",
]


@pytest.mark.parametrize("sql", UNASKED)
def test_no_query_of_a_real_client_is_refused(db: duckdb.DuckDBPyConnection, sql: str) -> None:
    local = duckdb.connect()
    local.register("items", ITEMS)
    expected = sorted(local.execute(sql.format(t="items")).fetchall(), key=repr)
    assert sorted(run_within(db, sql.format(t="db.main.items")), key=repr) == expected
