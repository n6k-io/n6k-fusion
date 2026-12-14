import duckdb
import pyarrow as pa
import pytest

from n6k_fusion import Database

from test_attach import run_within
from test_writes import ITEMS, Recorder


@pytest.fixture
def tables(database: Database, server_url: str, client: duckdb.DuckDBPyConnection) -> tuple[Recorder, Recorder]:
    a, b = Recorder(), Recorder()
    database.table("main.a", lambda: ITEMS.empty_table(), on_insert=a)
    database.table("main.b", lambda: ITEMS.empty_table(), on_insert=b)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    return a, b


ROW = "(1, 'x', 1.0, 'c')"


def test_rollback_never_reaches_python(client: duckdb.DuckDBPyConnection, tables: tuple[Recorder, Recorder]) -> None:
    a, _ = tables
    client.execute("BEGIN")
    run_within(client, f"INSERT INTO db.main.a VALUES {ROW}")
    run_within(client, "ROLLBACK")
    assert a.calls == []


def test_commit_applies_each_statement_in_order(
    client: duckdb.DuckDBPyConnection, tables: tuple[Recorder, Recorder]
) -> None:
    a, b = tables
    client.execute("BEGIN")
    run_within(client, "INSERT INTO db.main.a VALUES (1, 'first', 1.0, 'c')")
    run_within(client, "INSERT INTO db.main.b VALUES (2, 'second', 1.0, 'c')")
    run_within(client, "INSERT INTO db.main.a VALUES (3, 'third', 1.0, 'c')")
    assert a.calls == [] and b.calls == []
    run_within(client, "COMMIT")
    assert [[r["name"] for r in call] for call in a.calls] == [["first"], ["third"]]
    assert [[r["name"] for r in call] for call in b.calls] == [["second"]]


def test_read_inside_transaction(database: Database, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    database.table("main.items", lambda: pa.table({"id": pa.array([7], pa.int64())}))
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    client.execute("BEGIN")
    assert run_within(client, "SELECT * FROM db.main.items") == [(7,)]
    assert run_within(client, "SELECT * FROM db.main.items") == [(7,)]
    run_within(client, "COMMIT")


def test_commit_failure_reaches_client(database: Database, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    def refuse(rows: pa.Table) -> None:
        raise ValueError("ledger is closed")

    database.table("main.a", lambda: ITEMS.empty_table(), on_insert=refuse)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    client.execute("BEGIN")
    run_within(client, f"INSERT INTO db.main.a VALUES {ROW}")
    with pytest.raises(duckdb.Error, match="ledger is closed"):
        run_within(client, "COMMIT")


def test_failed_statement_discards_transaction(
    database: Database, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    a = Recorder()

    def broken() -> pa.Table:
        raise RuntimeError("source down")

    database.table("main.a", lambda: ITEMS.empty_table(), on_insert=a)
    database.table("main.broken", broken, arrow_schema=ITEMS)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    client.execute("BEGIN")
    run_within(client, f"INSERT INTO db.main.a VALUES {ROW}")
    with pytest.raises(duckdb.Error, match="source down"):
        run_within(client, "SELECT * FROM db.main.broken")
    # As in DuckDB itself, COMMIT after a failed statement succeeds and rolls back.
    run_within(client, "COMMIT")
    assert a.calls == []


def test_disconnect_mid_transaction_applies_nothing(
    database: Database, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    a = Recorder()
    database.table("main.a", lambda: ITEMS.empty_table(), on_insert=a)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    client.execute("BEGIN")
    run_within(client, f"INSERT INTO db.main.a VALUES {ROW}")
    client.close()
    assert a.calls == []


def test_commit_is_not_atomic_across_tables(database: Database, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    """Limit, pinned: each insert is applied in turn, so one that fails leaves earlier ones applied."""
    a = Recorder()

    def refuse(rows: pa.Table) -> None:
        raise ValueError("b refuses")

    database.table("main.a", lambda: ITEMS.empty_table(), on_insert=a)
    database.table("main.b", lambda: ITEMS.empty_table(), on_insert=refuse)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    client.execute("BEGIN")
    run_within(client, f"INSERT INTO db.main.a VALUES {ROW}")
    run_within(client, f"INSERT INTO db.main.b VALUES {ROW}")
    with pytest.raises(duckdb.Error, match="b refuses"):
        run_within(client, "COMMIT")
    assert len(a.calls) == 1


def test_transaction_does_not_read_its_own_inserts(
    database: Database, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    """Limit, pinned: reads come from the table's Python function, which has not seen uncommitted rows."""
    database.table("main.a", lambda: ITEMS.empty_table(), on_insert=Recorder())
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    client.execute("BEGIN")
    run_within(client, f"INSERT INTO db.main.a VALUES {ROW}")
    assert run_within(client, "SELECT count(*) FROM db.main.a") == [(0,)]
    run_within(client, "ROLLBACK")
