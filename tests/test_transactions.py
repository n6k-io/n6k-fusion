import duckdb
import pyarrow as pa
import pytest
from conftest import Web
from helpers import ITEMS, assert_eventually_equals, run_within
from n6k_fusion import Event, PythonDatabase, Rows, Server
from test_writes import Recorder


@pytest.fixture
def tables(database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection) -> tuple[Recorder, Recorder]:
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


def test_commit_hands_over_the_write(client: duckdb.DuckDBPyConnection, tables: tuple[Recorder, Recorder]) -> None:
    a, b = tables
    client.execute("BEGIN")
    run_within(client, "INSERT INTO db.main.a VALUES (1, 'first', 1.0, 'c'), (2, 'second', 1.0, 'c')")
    assert a.calls == []
    run_within(client, "COMMIT")
    assert [[r["name"] for r in call] for call in a.calls] == [["first", "second"]] and b.calls == []


@pytest.mark.parametrize(
    "then",
    [
        "INSERT INTO db.main.a VALUES (2, 'y', 1.0, 'c')",
        "INSERT INTO db.main.b VALUES (2, 'y', 1.0, 'c')",
        "SELECT * FROM db.main.a",
        "SELECT * FROM db.main.b",
    ],
)
def test_nothing_after_a_write(client: duckdb.DuckDBPyConnection, tables: tuple[Recorder, Recorder], then: str) -> None:
    """A second write could fail once the first is done; a read would not see the first."""
    a, b = tables
    client.execute("BEGIN")
    run_within(client, f"INSERT INTO db.main.a VALUES {ROW}")
    with pytest.raises(duckdb.TransactionException, match="does not support transactions"):
        run_within(client, then)
    run_within(client, "COMMIT")
    assert a.calls == [] and b.calls == []


def test_reads_before_a_write(client: duckdb.DuckDBPyConnection, tables: tuple[Recorder, Recorder]) -> None:
    a, _ = tables
    client.execute("BEGIN")
    run_within(client, "SELECT * FROM db.main.b")
    run_within(client, "SELECT * FROM db.main.a")
    run_within(client, f"INSERT INTO db.main.a VALUES {ROW}")
    run_within(client, "COMMIT")
    assert len(a.calls) == 1


def test_read_inside_transaction(database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    database.table("main.items", lambda: pa.table({"id": pa.array([7], pa.int64())}))
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    client.execute("BEGIN")
    assert run_within(client, "SELECT * FROM db.main.items") == [(7,)]
    assert run_within(client, "SELECT * FROM db.main.items") == [(7,)]
    run_within(client, "COMMIT")


def test_commit_failure_reaches_client(
    database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    def refuse(rows: Rows) -> None:
        raise ValueError("ledger is closed")

    database.table("main.a", lambda: ITEMS.empty_table(), on_insert=refuse)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    client.execute("BEGIN")
    run_within(client, f"INSERT INTO db.main.a VALUES {ROW}")
    with pytest.raises(duckdb.Error, match="ledger is closed"):
        run_within(client, "COMMIT")


def test_failed_statement_discards_transaction(
    server: Server, database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    a = Recorder()

    def broken() -> pa.Table:
        raise RuntimeError("source down")

    database.table("main.a", lambda: ITEMS.empty_table(), on_insert=a)
    other = PythonDatabase()
    other.table("main.broken", broken, returns=ITEMS)
    server.add("other", other)
    for name in ("db", "other"):
        client.execute(f"ATTACH 'n6k://{server_url}' AS {name} (TYPE n6k)")
    client.execute("BEGIN")
    run_within(client, f"INSERT INTO db.main.a VALUES {ROW}")
    with pytest.raises(duckdb.Error, match="source down"):
        run_within(client, "SELECT * FROM other.main.broken")
    # As in DuckDB itself, COMMIT after a failed statement succeeds and rolls back.
    run_within(client, "COMMIT")
    assert a.calls == []


def test_disconnect_mid_transaction_applies_nothing(
    database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection, web: Web
) -> None:
    a = Recorder()
    database.table("main.a", lambda: ITEMS.empty_table(), on_insert=a)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    client.execute("BEGIN")
    run_within(client, f"INSERT INTO db.main.a VALUES {ROW}")
    client.close()
    web.wait_until_clients_left(server_url)
    assert a.calls == []


def test_idle_transaction_is_rolled_back_and_the_client_goes_on(
    database: PythonDatabase, client: duckdb.DuckDBPyConnection, web: Web
) -> None:
    saved: list[pa.Table] = []
    schema = pa.schema([("id", pa.int64())])
    database.table("main.t", schema.empty_table, on_insert=saved.append)
    events: list[Event] = []
    server = Server(idle_timeout=1, on_event=events.append)
    server.add("db", database)
    web.servers[0] = server
    client.execute(f"ATTACH 'n6k://127.0.0.1:{web.port}/0' AS db (TYPE n6k)")
    client.execute("BEGIN")
    run_within(client, "INSERT INTO db.main.t VALUES (1)")
    assert_eventually_equals(lambda: [e.outcome for e in events if e.kind == "transaction"], ["idle"])
    with pytest.raises(duckdb.Error, match="rolled back"):
        client.execute("COMMIT")
    assert saved == []
    run_within(client, "INSERT INTO db.main.t VALUES (2)")
    assert [rows.to_pylist() for rows in saved] == [[{"id": 2}]]


@pytest.mark.parametrize("timeout", [0, -1, float("inf"), float("nan")])
def test_idle_timeout_is_positive(timeout: float) -> None:
    with pytest.raises(ValueError, match="idle_timeout"):
        Server(idle_timeout=timeout)
