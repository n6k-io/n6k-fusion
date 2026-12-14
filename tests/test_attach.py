import threading
import time

import duckdb
import pytest
import pyarrow as pa

from n6k_fusion import Database

ITEMS = pa.table({"id": pa.array([1, 2], pa.int64()), "name": ["a", "b"]})


def test_show_tables(database: Database, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    database.table("main.items", lambda: ITEMS, primary_keys=["id"])
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    tables = client.execute("SELECT table_name FROM duckdb_tables() WHERE database_name = 'db'").fetchall()
    assert tables == [("items",)]
    columns = client.execute("DESCRIBE db.main.items").fetchall()
    assert [(c[0], c[1], c[3]) for c in columns] == [("id", "BIGINT", "PRI"), ("name", "VARCHAR", None)]


def run_within(client: duckdb.DuckDBPyConnection, sql: str, seconds: float = 10) -> list[tuple[object, ...]]:
    """The query's rows; a hang fails the test instead of the run."""
    outcome: list[object] = []

    def run() -> None:
        try:
            outcome.append(client.execute(sql).fetchall())
        except BaseException as exc:
            outcome.append(exc)

    thread = threading.Thread(target=run)
    thread.start()
    thread.join(timeout=seconds)
    if thread.is_alive():
        client.interrupt()
        thread.join(timeout=seconds)
        pytest.fail(f"{sql!r} did not finish within {seconds}s")
    if isinstance(outcome[0], BaseException):
        raise outcome[0]
    return outcome[0]  # type: ignore[return-value]


def test_select_star(database: Database, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    database.table("main.items", lambda: ITEMS, primary_keys=["id"])
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    assert run_within(client, "SELECT * FROM db.main.items") == [(1, "a"), (2, "b")]


def test_select_calls_python_per_query(database: Database, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    rows = [ITEMS]
    database.table("main.items", lambda: rows[0], arrow_schema=ITEMS.schema)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    assert run_within(client, "SELECT * FROM db.main.items") == [(1, "a"), (2, "b")]
    rows[0] = ITEMS.slice(1)
    assert run_within(client, "SELECT * FROM db.main.items") == [(2, "b")]


def test_select_from_second_schema(database: Database, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    database.table("main.items", lambda: ITEMS)
    database.table("other.items", lambda: ITEMS.slice(0, 1))
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    assert run_within(client, "SELECT * FROM db.other.items") == [(1, "a")]


def test_python_error_reaches_client(database: Database, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    def broken() -> pa.Table:
        raise RuntimeError("source exploded")

    database.table("main.items", broken, arrow_schema=ITEMS.schema)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    with pytest.raises(duckdb.Error, match="source exploded"):
        run_within(client, "SELECT * FROM db.main.items")


def test_interrupted_query_leaves_connection_usable(
    database: Database, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    release = threading.Event()

    def slow() -> pa.Table:
        release.wait(20)
        return ITEMS

    database.table("main.slow", slow, arrow_schema=ITEMS.schema)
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
        time.sleep(1)
        client.interrupt()
        thread.join(timeout=5)
        assert not thread.is_alive(), "interrupt did not stop the query"
        assert len(failure) == 1 and isinstance(failure[0], duckdb.InterruptException)
    finally:
        release.set()
        thread.join(timeout=20)
    assert run_within(client, "SELECT * FROM db.main.items") == [(1, "a"), (2, "b")]


def test_large_result_respects_credits(database: Database, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    n = 200_000
    big = pa.table({"id": pa.array(range(n), pa.int64()), "name": [f"n{i}" for i in range(n)]})
    database.table("main.big", lambda: big)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    assert run_within(client, "SELECT count(*), sum(id) FROM db.main.big", seconds=30) == [(n, n * (n - 1) // 2)]
