import asyncio
from collections.abc import Callable

import duckdb
import pyarrow as pa
import pytest
from helpers import ITEMS, Cut, Recorder, Web, assert_eventually_equals, run_within
from n6k_fusion import Event, PythonDatabase, Rows, Server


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
    database: PythonDatabase,
    server_url: str,
    client: duckdb.DuckDBPyConnection,
    web: Web,
    through: Callable[[str], Cut],
) -> None:
    a = Recorder()
    database.table("main.a", lambda: ITEMS.empty_table(), on_insert=a)
    cut = through(f"n6k://{server_url}")
    client.execute(f"ATTACH '{cut.url}' AS db (TYPE n6k)")
    client.execute("BEGIN")
    run_within(client, f"INSERT INTO db.main.a VALUES {ROW}")
    cut.leave()
    web.wait_until_clients_left(server_url)
    assert a.calls == []


async def test_idle_transaction_is_rolled_back_and_its_session_goes_on(database: PythonDatabase) -> None:
    """A session's statement is not idle while it runs, however long that takes: only what waits for the next is."""
    saved: list[Rows] = []
    schema = pa.schema([("id", pa.int64())])
    database.table("main.t", schema.empty_table, on_insert=saved.append)
    events: list[Event] = []
    server = Server(idle_timeout=0.05, on_event=events.append)
    server.add("db", database)
    await server.wait_until_open()
    async with server.session() as session:
        await session.execute("INSERT INTO db.main.t VALUES (1)")
        await asyncio.to_thread(
            assert_eventually_equals, lambda: [e.outcome for e in events if e.kind == "transaction"], ["idle"]
        )
        with pytest.raises(ValueError, match="idle"):
            await session.commit()
        assert saved == []
        await session.rollback()
        assert len(await session.query("SELECT * FROM db.main.t")) == 0


@pytest.mark.parametrize("timeout", [0, -1, float("inf"), float("nan")])
def test_idle_timeout_is_positive(timeout: float) -> None:
    with pytest.raises(ValueError, match="idle_timeout"):
        Server(idle_timeout=timeout)
