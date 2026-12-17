"""`IN` and `NOT IN` a subquery with NULLs: DuckDB's answers, on tables Python computes."""

import duckdb
import pyarrow as pa
import pytest
from helpers import run_within
from n6k_fusion import PythonDatabase

QUERIES = {
    "not_in_nulls": "SELECT x FROM {a} WHERE x NOT IN (SELECT y FROM {b})",
    "not_in_null_key": "SELECT x FROM {a} WHERE x NOT IN (SELECT y FROM {b} WHERE y = 1)",
    "not_in_empty": "SELECT x FROM {a} WHERE x NOT IN (SELECT y FROM {b} WHERE y = 99)",
    "in_selected": "SELECT x, x IN (SELECT y FROM {b}) FROM {a}",
    "in_or": "SELECT x FROM {a} WHERE x = 2 OR x IN (SELECT y FROM {b})",
    "not_in_correlated": "SELECT x FROM {a} a WHERE x NOT IN (SELECT y FROM {b} b WHERE b.g = a.g)",
    "in_correlated_selected": "SELECT x, g, x IN (SELECT y FROM {b} b WHERE b.g = a.g) FROM {a} a",
    "pair_not_in": "SELECT x FROM {a} WHERE (x, g) NOT IN (SELECT y, g FROM {b})",
    "pair_in_selected": "SELECT x, g, (x, g) IN (SELECT y, g FROM {b}) FROM {a}",
    "not_exists": "SELECT x FROM {a} a WHERE NOT EXISTS (SELECT 1 FROM {b} b WHERE b.y = a.x)",
    "exists_selected": "SELECT x, EXISTS (SELECT 1 FROM {b} b WHERE b.y = a.x) FROM {a} a",
}


@pytest.mark.parametrize("query", QUERIES)
def test_in_subquery(database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection, query: str) -> None:
    ints = pa.int64()
    database.table(
        "main.a", lambda: pa.table({"x": pa.array([1, 2, None, 2], ints), "g": pa.array([1, 1, 2, 3], ints)})
    )
    database.table("main.b", lambda: pa.table({"y": pa.array([1, None, 5], ints), "g": pa.array([1, 1, 2], ints)}))
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    client.execute("CREATE TABLE memory.a AS FROM db.main.a; CREATE TABLE memory.b AS FROM db.main.b")
    expected = run_within(client, QUERIES[query].format(a="memory.a", b="memory.b"))
    got = run_within(client, QUERIES[query].format(a="db.main.a", b="db.main.b"))
    assert sorted(got, key=str) == sorted(expected, key=str)
