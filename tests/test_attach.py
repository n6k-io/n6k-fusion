import threading

import duckdb
import pytest
import pyarrow as pa

from n6k_fusion import Server

ITEMS = pa.table({"id": pa.array([1, 2], pa.int64()), "name": ["a", "b"]})


def test_show_tables(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    server.table("main", "items", lambda: ITEMS, primary_keys=["id"])
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    tables = client.execute("SELECT table_name FROM duckdb_tables() WHERE database_name = 'db'").fetchall()
    assert tables == [("items",)]
    columns = client.execute("DESCRIBE db.main.items").fetchall()
    assert [(c[0], c[1], c[3]) for c in columns] == [("id", "BIGINT", "PRI"), ("name", "VARCHAR", None)]


def test_select_fails_fast_until_reads_are_served(
    server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    server.table("main", "items", lambda: ITEMS, primary_keys=["id"])
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    outcome: list[BaseException] = []

    def select() -> None:
        try:
            client.execute("SELECT * FROM db.main.items").fetchall()
        except BaseException as exc:
            outcome.append(exc)

    thread = threading.Thread(target=select)
    thread.start()
    thread.join(timeout=10)
    if thread.is_alive():
        client.interrupt()
        thread.join(timeout=10)
        pytest.fail("SELECT did not finish within 10s")
    assert len(outcome) == 1 and isinstance(outcome[0], duckdb.Error)
    assert "reads are not served yet" in str(outcome[0])
