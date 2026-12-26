"""Read queries: same rows as local DuckDB, and the whole query runs on the server."""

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

QUERIES = {
    "scan": "SELECT * FROM db.main.items",
    "project_filter": "SELECT name, price*2 AS p2 FROM db.main.items WHERE price > 2 AND cat = 'x'",
    "limit_sort": "SELECT * FROM db.main.items ORDER BY price DESC LIMIT 2",
    "agg": "SELECT cat, count(*), sum(price), avg(price) FROM db.main.items GROUP BY cat",
    "int_sum": "SELECT cat, sum(id), sum(id) > 2 FROM db.main.items GROUP BY cat",
    "join": "SELECT i.name, o.qty FROM db.main.items i JOIN db.main.orders o ON o.item_id = i.id",
    "in_like_case": (
        "SELECT CASE WHEN price > 3 THEN 'hi' ELSE 'lo' END, upper(name) FROM db.main.items "
        "WHERE id IN (1,2) OR name LIKE 'c%'"
    ),
    "window": "SELECT id, row_number() OVER (PARTITION BY cat ORDER BY price) FROM db.main.items",
    "union": "SELECT id FROM db.main.items UNION ALL SELECT oid FROM db.main.orders",
    "functions": (
        "SELECT date_trunc('month', make_date(2024, id, 5)), "
        "sqrt(price), median(price) "
        "FROM db.main.items WHERE sqrt(price) > 1 GROUP BY ALL"
    ),
    "near_join": "SELECT i.name, v.x FROM db.main.items i JOIN (VALUES (1,'one'),(2,'two')) v(id,x) USING (id)",
}


@pytest.fixture
def db(database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyConnection:
    database.table("main.items", lambda: ITEMS)
    database.table("main.orders", lambda: ORDERS)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    return client


@pytest.mark.parametrize("name", list(QUERIES))
def test_rows_match_duckdb(db: duckdb.DuckDBPyConnection, name: str) -> None:
    local = duckdb.connect()
    local.execute("ATTACH ':memory:' AS db")
    for table, rows in (("items", ITEMS), ("orders", ORDERS)):
        local.register("rows", rows)
        local.execute(f"CREATE TABLE db.main.{table} AS FROM rows")
    expected = sorted(local.execute(QUERIES[name]).fetchall(), key=repr)
    assert sorted(run_within(db, QUERIES[name]), key=repr) == expected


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
    "SELECT s FROM {t} WHERE s LIKE 'a\\%'",
    "SELECT s FROM {t} WHERE s LIKE 'a\\b'",
    "SELECT s FROM {t} WHERE s NOT LIKE '%a%'",
    "SELECT x * 2, x + x, x - 1, x / 0 FROM {t}",
    "SELECT count(*), count(s), count(x), sum(x), avg(x), min(x), max(x), min(s), max(s) FROM {t}",
    # DuckDB sends this as a LEFT join with no condition.
    "SELECT s, (SELECT count(*) FROM {t} b WHERE b.s = a.s) FROM {t} a",
]

# Accepted differences (docs/differences.md): (query, n6k-fusion's rows, DuckDB's rows).
KNOWN_DIFFERENCES = [
    ("SELECT upper(s) FROM {t} WHERE s = 'straße'", [("STRASSE",)], [("STRAẞE",)]),
    ("SELECT lower(s) FROM {t} WHERE s = 'İstanbul'", [("i̇stanbul",)], [("istanbul",)]),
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


def test_subquery_of_many_rows_fails(edges: duckdb.DuckDBPyConnection) -> None:
    sql = "SELECT a.s, (SELECT b.s FROM {t} b WHERE b.x > a.x) FROM {t} a"
    said = "More than one row returned by a subquery used as an expression"
    with pytest.raises(duckdb.Error, match=said):
        local_duckdb(sql)
    with pytest.raises(duckdb.Error, match=said):
        run_within(edges, sql.format(t="db.main.edges"))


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
    plan = explain(db, QUERIES[name])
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
