import threading

import duckdb
import pyarrow as pa
import pytest
from helpers import HANGS_S, run_within
from n6k_fusion import PythonDatabase

ITEMS = pa.table({"id": pa.array([1, 2], pa.int64()), "name": ["a", "b"]})


def test_show_tables(database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    database.table("main.items", lambda: ITEMS, primary_keys=["id"])
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    tables = client.execute("SELECT table_name FROM duckdb_tables() WHERE database_name = 'db'").fetchall()
    assert tables == [("items",)]
    columns = client.execute("DESCRIBE db.main.items").fetchall()
    assert [(c[0], c[1], c[3]) for c in columns] == [("id", "BIGINT", "PRI"), ("name", "VARCHAR", None)]


def test_select_star(database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    database.table("main.items", lambda: ITEMS, primary_keys=["id"])
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    assert run_within(client, "SELECT * FROM db.main.items") == [(1, "a"), (2, "b")]


def test_select_calls_python_per_query(
    database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    rows = [ITEMS]
    database.table("main.items", lambda: rows[0], returns=ITEMS.schema, cache=False)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    assert run_within(client, "SELECT * FROM db.main.items") == [(1, "a"), (2, "b")]
    rows[0] = ITEMS.slice(1)
    assert run_within(client, "SELECT * FROM db.main.items") == [(2, "b")]


def test_select_from_second_schema(
    database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    database.table("main.items", lambda: ITEMS)
    database.table("other.items", lambda: ITEMS.slice(0, 1))
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    assert run_within(client, "SELECT * FROM db.other.items") == [(1, "a")]


def test_python_error_reaches_client(
    database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    def broken() -> pa.Table:
        raise RuntimeError("source exploded")

    database.table("main.items", broken, returns=ITEMS.schema)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    with pytest.raises(duckdb.Error, match="source exploded"):
        run_within(client, "SELECT * FROM db.main.items")


def test_interrupted_query_leaves_connection_usable(
    database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    started, release = threading.Event(), threading.Event()

    def slow() -> pa.Table:
        started.set()
        release.wait(HANGS_S)
        return ITEMS

    database.table("main.slow", slow, returns=ITEMS.schema)
    database.table("main.items", lambda: ITEMS)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    failure: list[BaseException] = []

    def run() -> None:
        try:
            client.execute("SELECT * FROM db.main.slow").fetchall()
        except BaseException as exc:
            failure.append(exc)

    thread = threading.Thread(target=run)
    thread.start()
    try:
        assert started.wait(HANGS_S)
        client.interrupt()
        thread.join(timeout=HANGS_S)
        assert not thread.is_alive(), "interrupt did not stop the query"
        assert len(failure) == 1 and isinstance(failure[0], duckdb.InterruptException)
    finally:
        release.set()
        thread.join(timeout=HANGS_S)
    assert run_within(client, "SELECT * FROM db.main.items") == [(1, "a"), (2, "b")]


def test_large_result_arrives_whole(
    database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    n = 200_000
    big = pa.table({"id": pa.array(range(n), pa.int64()), "name": [f"n{i}" for i in range(n)]})
    database.table("main.big", lambda: big)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    rows = run_within(client, "SELECT id, name FROM db.main.big")
    assert sorted(rows) == [(i, f"n{i}") for i in range(n)]
