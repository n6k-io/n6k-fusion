"""`Server.session`: SQL from the host, run as a client with its context would run it. Planning and what is refused is
tested in Rust: `crates/host-sql`."""

import asyncio
import contextlib
import threading
import time
from collections.abc import Awaitable
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import n6k_fusion
import psycopg
import pyarrow as pa
import pytest
from helpers import PG, PG_DATABASE, run_within
from n6k_fusion import DuckDB, Event, PythonDatabase, Server
from providers import Provider, Row

ROWS: list[Row] = [(1, "ann", 1.0, "x"), (2, "bob", 2.0, "y"), (3, "cy", 3.0, "x")]
ALL = {"select": True, "insert": True, "update": True, "delete": True}
READ = {"select": True}


async def serving(provider: n6k_fusion.Provider, verbs: dict[str, bool] = ALL, **options: Any) -> Server:
    server = Server(**options)
    provider.set_grants({"main.items": verbs})
    server.add("d", provider)
    await server.wait_until_open()
    return server


def python_database(name: str, table: pa.Table) -> PythonDatabase:
    database = PythonDatabase()
    database.table(name, lambda: table)
    return database


def rows_of(rows: n6k_fusion.Rows) -> list[tuple[Any, ...]]:
    return [tuple(row.values()) for row in rows.to_pylist()]


async def test_reads_and_writes(provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session() as s:
        assert rows_of(await s.query("SELECT * FROM d.main.items ORDER BY id")) == ROWS
        # A database without transactions takes one write in each.
        assert await s.execute("INSERT INTO d.main.items VALUES (4, 'dee', 4.0, 'y')") == 1
        await s.commit()
        assert await s.execute("UPDATE d.main.items SET price = price + 10 WHERE cat = 'x'") == 2
        await s.commit()
        assert await s.execute("DELETE FROM d.main.items WHERE id = 2") == 1
        await s.commit()
    assert provider.stored() == [(1, "ann", 11.0, "x"), (3, "cy", 13.0, "x"), (4, "dee", 4.0, "y")]


async def test_text_is_read_however_it_is_held() -> None:
    async with Server().session() as s:
        assert (await s.query("SELECT md5('a') AS m")).to_pylist() == [{"m": "0cc175b9c0f1b6a831c399e269772661"}]
        joined = await s.query("SELECT string_agg(c, ',') AS s FROM (VALUES ('a'), ('b')) t(c)")
        assert joined.to_pydict() == {"s": ["a,b"]}
        assert pa.table(joined).to_pydict() == {"s": ["a,b"]}


async def test_a_null_of_no_type(provider: Provider) -> None:
    server = await serving(provider.make(ROWS), READ)
    items = "d.main.items"
    async with server.session() as s:
        for sql, expected in [
            (f"SELECT id, NULL AS x FROM {items} ORDER BY id", [(1, None), (2, None), (3, None)]),
            (f"SELECT count(*), NULL FROM {items}", [(3, None)]),
            (f"SELECT coalesce(NULL, NULL), CASE WHEN id = 1 THEN NULL END FROM {items} WHERE id = 1", [(None, None)]),
            (f"SELECT id + NULL FROM {items} WHERE id = 1", [(None,)]),
            (f"SELECT id FROM {items} WHERE id = 1 UNION ALL SELECT NULL FROM {items} WHERE id = 2", [(1,), (None,)]),
            (f"SELECT x FROM (SELECT id, NULL AS x FROM {items}) t WHERE x IS NULL AND id = 1", [(None,)]),
        ]:
            assert rows_of(await s.query(sql)) == expected, sql


async def test_functions(provider: Provider) -> None:
    server = await serving(provider.make(ROWS), READ)
    month = "date_trunc('month', CAST('2024-01-30' AS TIMESTAMP))"
    async with server.session() as s:
        for sql, expected in [
            (f"SELECT DISTINCT CAST({month} AS DATE) AS m FROM d.main.items WHERE id < 3", [(date(2024, 1, 1),)]),
            (f"SELECT count(*) AS n FROM d.main.items WHERE {month} < CAST('2024-01-02' AS TIMESTAMP)", [(3,)]),
            (
                "SELECT sqrt(price + 1) AS r, name || cat AS s, id % 2 AS odd FROM d.main.items WHERE id = 3",
                [(2.0, "cyx", 1)],
            ),
        ]:
            assert rows_of(await s.query(sql)) == expected, sql


async def test_answers_as_duckdb_does(provider: Provider) -> None:
    held: list[Row] = [(1, "ann", 1.5, "x"), (2, "Bob", None, "y"), (3, "cy", 4.0, "x")]
    server = await serving(provider.make(held), READ)
    items = "d.main.items"
    shifted = f"(SELECT id + 2 AS id, cat AS m FROM {items}) b"
    numbers = f"(SELECT unnest(generate_series(2, (SELECT max(id) FROM {items}))) AS n) s"
    async with server.session() as s:
        for sql, expected in [
            (f"SELECT median(id) AS a, median(price) AS b FROM {items}", [(2.0, 2.75)]),
            (f"SELECT stddev(id) AS a, stddev_pop(price) AS b FROM {items}", [(1.0, 1.25)]),
            (f"SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY price) AS a FROM {items}", [(2.75,)]),
            (
                f"SELECT least(price, id) AS a, greatest(id, 2) AS b FROM {items} ORDER BY id",
                [(1.0, 2), (2.0, 2), (3.0, 3)],
            ),
            (f"SELECT id FROM {items} WHERE name ILIKE 'bO%'", [(2,)]),
            (f"SELECT id FROM {items} WHERE name LIKE 'b%'", []),
            (f"SELECT id FROM {items} WHERE name NOT ILIKE 'A%' ORDER BY id", [(2,), (3,)]),
            (
                f"SELECT id, name, m FROM {items} FULL JOIN {shifted} USING (id) ORDER BY id",
                [(1, "ann", None), (2, "Bob", None), (3, "cy", "x"), (4, None, "y"), (5, None, "x")],
            ),
            (
                f"SELECT n, name FROM {numbers} JOIN {items} i ON i.id = s.n ORDER BY n",
                [(2, "Bob"), (3, "cy")],
            ),
        ]:
            assert rows_of(await s.query(sql)) == expected, sql
        twice = pa.table(await s.query(f"SELECT id, id, price AS id FROM {items} WHERE id = 1"))
    assert (twice.column_names, [column.to_pylist() for column in twice.columns]) == (["id"] * 3, [[1], [1], [1.5]])


async def test_rows_read_as_arrow(provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session() as s:
        table = pa.table(await s.query("SELECT id, name FROM d.main.items WHERE id = 1"))
    assert table.to_pylist() == [{"id": 1, "name": "ann"}]


@pytest.mark.parametrize("provider", ["postgres"], indirect=True)
async def test_writes_wait_for_commit(provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session() as s:
        await s.execute("DELETE FROM d.main.items WHERE id = 1")
        await s.execute("UPDATE d.main.items SET name = 'q' WHERE id = 2")
        assert rows_of(await s.query("SELECT id, name FROM d.main.items ORDER BY id")) == [(2, "q"), (3, "cy")]
        assert provider.stored() == ROWS
        await s.rollback()
        assert provider.stored() == ROWS
        await s.execute("DELETE FROM d.main.items WHERE id = 1")
        await s.commit()
    assert provider.stored() == ROWS[1:]


@pytest.mark.parametrize("provider", ["postgres"], indirect=True)
async def test_leaving_without_commit_rolls_back(provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session() as s:
        await s.execute("DELETE FROM d.main.items")
    assert provider.stored() == ROWS


@pytest.mark.parametrize("provider", ["postgres"], indirect=True)
async def test_an_error_while_running_rolls_back(provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session() as s:
        await s.execute("DELETE FROM d.main.items WHERE id = 1")
        with pytest.raises(ValueError):
            await s.execute("INSERT INTO d.main.items VALUES (2, 'again', 1.0, 'x')")
        with pytest.raises(ValueError, match="rolled back"):
            await s.query("SELECT * FROM d.main.items")
        await s.rollback()
        assert len(await s.query("SELECT * FROM d.main.items")) == 3
    assert provider.stored() == ROWS


async def test_what_is_refused() -> None:
    server = await serving(python_database("main.items", pa.table({"id": [1]})), READ)
    async with server.session() as s:
        with pytest.raises(PermissionError):
            await s.query("SELECT * FROM d.main.nothing")
        with pytest.raises(ValueError, match="execute"):
            await s.query("DELETE FROM d.main.items")
        with pytest.raises(ValueError, match="query"):
            await s.execute("SELECT 1")
        # Refused before it ran: the transaction goes on.
        assert len(await s.query("SELECT * FROM d.main.items")) == 1


async def test_context_is_what_grants_and_callbacks_read() -> None:
    seen: list[dict[str, object]] = []

    held = pa.table({"id": [1, 2], "owner": ["ann", "bob"]})

    def items() -> pa.Table:
        seen.append(n6k_fusion.context())
        return held

    database = PythonDatabase()
    database.table("main.items", items, returns=held.schema, cache=False)
    server = Server()
    database.set_grants({"main.items": {"select": "owner = $sub"}})
    server.add("d", database)
    server.add("other", python_database("main.t", pa.table({"a": [1]})), include="$sub = 'bob'")
    await server.wait_until_open()
    async with server.session({"sub": "ann"}) as s:
        assert rows_of(await s.query("SELECT id FROM d.main.items")) == [(1,)]
        with pytest.raises(PermissionError):
            await s.query("SELECT * FROM other.main.t")
    assert seen == [{"sub": "ann"}]
    with pytest.raises(ValueError, match="context value"):
        server.session({"sub": object()})


async def test_events_are_told() -> None:
    events: list[Event] = []
    server = await serving(python_database("main.items", pa.table({"id": [1, 2]})), READ, on_event=events.append)
    async with server.session({"sub": "ann"}) as s:
        await s.query("SELECT * FROM d.main.items")
    for _ in range(100):
        if any(e.kind == "statement" for e in events):
            break
        await asyncio.sleep(0.01)
    (statement,) = [e for e in events if e.kind == "statement"]
    assert (statement.verb, statement.tables, statement.rows) == ("select", ["d.main.items"], 2)
    assert statement.context == {"sub": "ann"}


async def test_memory_limit_holds() -> None:
    big = pa.table({"id": list(range(200_000)), "name": ["x" * 100] * 200_000})
    server = await serving(python_database("main.items", big), READ, client_memory_limit=1 << 20)
    async with server.session() as s:
        with pytest.raises(n6k_fusion.OutOfMemory, match="memory"):
            await s.query("SELECT * FROM d.main.items")


@pytest.mark.parametrize("sql", ["SELEC 1", "SELECT nope FROM d.main.items", "SELECT 1 // 0"])
async def test_wrong_sql_is_a_plain_value_error(sql: str) -> None:
    server = await serving(python_database("main.items", pa.table({"id": [1]})), READ)
    async with server.session() as s:
        with pytest.raises(ValueError) as raised:
            await s.query(sql)
    assert raised.type is ValueError


# DuckDB counts its rows for minutes, on every core.
SLOW = "SELECT n FROM d.main.slow"
SLOW_GRANTS = {"main.slow": READ, "main.items": READ}


def duckdb_with_slow_view(tmp_path: Path) -> DuckDB:
    boot = tmp_path / "boot.sql"
    boot.write_text(
        "CREATE VIEW main.slow AS SELECT count(*) AS n FROM range(1000000) a, range(1000000) b;"
        "CREATE TABLE main.items AS SELECT range AS id FROM range(10);"
    )
    return DuckDB(sql=boot)


def busy_seconds(over: float) -> float:
    """CPU time this process takes, all its threads, while waiting ``over`` seconds."""
    start = time.process_time()
    time.sleep(over)
    return time.process_time() - start


async def cancelled(work: Awaitable[object]) -> None:
    task = asyncio.ensure_future(work)
    await asyncio.sleep(0.5)
    assert not task.done(), task
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


async def test_cancel_rolls_back_and_stops_duckdb(tmp_path: Path) -> None:
    events: list[Event] = []
    server = Server(on_event=events.append)
    server.add("d", duckdb_with_slow_view(tmp_path).provider(grants=SLOW_GRANTS))
    await server.wait_until_open()
    async with server.session() as s:
        await cancelled(s.query(SLOW))
        assert busy_seconds(1) < 0.3
        with pytest.raises(ValueError, match="rolled back"):
            await s.query("SELECT id FROM d.main.items WHERE id = 1")
        await s.rollback()
        assert len(await s.query("SELECT id FROM d.main.items WHERE id = 1")) == 1
    statements = [e for e in events if e.kind == "statement"]
    assert statements[0].outcome == "cancelled"


def test_a_client_interrupt_stops_duckdb(
    tmp_path: Path, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    server.add("d", duckdb_with_slow_view(tmp_path).provider(grants=SLOW_GRANTS))
    client.execute(f"ATTACH 'n6k://{server_url}' AS d (TYPE n6k, catalog 'd')")
    reading = threading.Thread(target=read_until_interrupted, args=(client,))
    reading.start()
    time.sleep(0.5)
    client.interrupt()
    reading.join(5)
    assert not reading.is_alive()
    assert busy_seconds(1) < 0.3


def read_until_interrupted(client: duckdb.DuckDBPyConnection) -> None:
    with contextlib.suppress(duckdb.Error):
        client.execute(SLOW).fetchall()


def pg_connection(autocommit: bool = False) -> psycopg.Connection:
    return psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"], autocommit=autocommit)


def waiting_on_locks(admin: psycopg.Connection) -> int:
    sql = "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND datname = current_database()"
    (count,) = admin.execute(sql).fetchone() or (0,)
    return int(count)


@pytest.mark.parametrize("provider", ["postgres"], indirect=True)
async def test_cancel_stops_postgres(provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    with pg_connection() as blocker, pg_connection(autocommit=True) as admin:
        blocker.execute("LOCK TABLE main.items IN ACCESS EXCLUSIVE MODE")
        async with server.session() as s:
            task = asyncio.ensure_future(s.execute("DELETE FROM d.main.items WHERE id = 1"))
            for _ in range(100):
                if waiting_on_locks(admin):
                    break
                await asyncio.sleep(0.05)
            assert waiting_on_locks(admin) == 1
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
            for _ in range(100):
                if not waiting_on_locks(admin):
                    break
                await asyncio.sleep(0.05)
            assert waiting_on_locks(admin) == 0
        blocker.rollback()
    assert provider.stored() == ROWS


@pytest.mark.parametrize("provider", ["postgres"], indirect=True)
async def test_cancel_during_commit_lets_it_end(provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    with pg_connection(autocommit=True) as admin:
        admin.execute("""
            CREATE OR REPLACE FUNCTION main.slowly() RETURNS trigger LANGUAGE plpgsql AS
                $$ BEGIN PERFORM pg_sleep(1); RETURN NULL; END $$;
            CREATE CONSTRAINT TRIGGER at_commit AFTER DELETE ON main.items
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION main.slowly();
        """)
    async with server.session() as s:
        await s.execute("DELETE FROM d.main.items WHERE id = 1")
        committing = asyncio.ensure_future(s.commit())
        await asyncio.sleep(0.3)
        committing.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await committing
        for _ in range(100):
            if provider.stored() == ROWS[1:]:
                break
            await asyncio.sleep(0.05)
    assert provider.stored() == ROWS[1:]


@pytest.mark.parametrize("provider", ["postgres"], indirect=True)
async def test_a_connection_lost_during_commit(provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    with pg_connection(autocommit=True) as admin:
        admin.execute("""
            CREATE OR REPLACE FUNCTION main.dies() RETURNS trigger LANGUAGE plpgsql AS
                $$ BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NULL; END $$;
            CREATE CONSTRAINT TRIGGER at_commit AFTER DELETE ON main.items
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION main.dies();
        """)
    async with server.session() as s:
        await s.execute("DELETE FROM d.main.items WHERE id = 1")
        with pytest.raises(n6k_fusion.Unavailable, match="lost during COMMIT.*may or may not be saved"):
            await s.commit()


def test_a_client_sums_integers_past_bigint(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    big = 2**63 - 2
    provided = python_database("main.items", pa.table({"id": [big, big - 1, 3]}))
    provided.set_grants({"main.items": READ})
    server.add("d", provided)
    client.execute(f"ATTACH 'n6k://{server_url}' AS d (TYPE n6k, catalog 'd')")
    assert run_within(client, "SELECT sum(id) FROM d.main.items") == [(2 * big + 2,)]


async def test_server_sql_runs_datafusion_functions() -> None:
    server = await serving(python_database("main.items", pa.table({"id": [1, 2, 3], "x": [4.0, 0.0, 9.0]})), READ)
    async with server.session() as s:
        assert rows_of(await s.query("SELECT sum(id) FROM d.main.items")) == [(6,)]
        assert rows_of(await s.query("SELECT power(x, 2.0), iszero(x) FROM d.main.items WHERE id = 2")) == [(0.0, True)]


@pytest.mark.parametrize("provider", ["postgres"], indirect=True)
async def test_a_call_postgres_lacks_runs_on_the_server(provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session() as s:
        assert rows_of(await s.query("SELECT id, iszero(price - 1.0) FROM d.main.items ORDER BY id")) == [
            (1, True),
            (2, False),
            (3, False),
        ]


async def test_a_call_duckdb_lacks_runs_on_the_server(tmp_path: Path) -> None:
    boot = tmp_path / "boot.sql"
    boot.write_text("CREATE TABLE main.items AS SELECT range AS id, CAST(range AS DOUBLE) AS price FROM range(3);")
    server = Server()
    server.add("d", DuckDB(sql=boot).provider(grants={"main.items": READ}))
    await server.wait_until_open()
    async with server.session() as s:
        assert rows_of(await s.query("SELECT id, iszero(price) FROM d.main.items ORDER BY id")) == [
            (0, True),
            (1, False),
            (2, False),
        ]


# The grant hides the first; each condition fails on it alone.
HELD: list[Row] = [(1, "HIDDEN", 1.0, "x"), (2, "5", 2.0, "y"), (3, "7", 3.0, "y")]
FAILING_ON_THE_HIDDEN = {
    "CAST(name AS BIGINT) = 5": [(2,)],
    # 30! overflows; 20! and 10! do not.
    "factorial(CAST(40 - 10 * price AS INTEGER)) > 0": [(2,), (3,)],
}


@pytest.mark.parametrize("condition", FAILING_ON_THE_HIDDEN)
async def test_a_call_never_sees_a_hidden_row(provider: Provider, condition: str) -> None:
    server = await serving(provider.make(HELD), {**READ, "select": "cat = 'y'"})  # type: ignore[dict-item]
    async with server.session() as s:
        found = await s.query(f"SELECT id FROM d.main.items WHERE {condition} ORDER BY id")
    assert rows_of(found) == FAILING_ON_THE_HIDDEN[condition]


@pytest.mark.parametrize("condition", FAILING_ON_THE_HIDDEN)
async def test_a_call_never_sees_a_hidden_row_in_duckdb(tmp_path: Path, condition: str) -> None:
    boot = tmp_path / "boot.sql"
    boot.write_text(
        "CREATE TABLE main.items (id BIGINT, name VARCHAR, price DOUBLE, cat VARCHAR);"
        "INSERT INTO main.items VALUES (1, 'HIDDEN', 1.0, 'x'), (2, '5', 2.0, 'y'), (3, '7', 3.0, 'y');"
    )
    server = Server()
    server.add("d", DuckDB(sql=boot).provider(grants={"main.items": {"select": "cat = 'y'"}}))
    await server.wait_until_open()
    async with server.session() as s:
        found = await s.query(f"SELECT id FROM d.main.items WHERE {condition} ORDER BY id")
    assert rows_of(found) == FAILING_ON_THE_HIDDEN[condition]


@pytest.mark.parametrize("condition", FAILING_ON_THE_HIDDEN)
def test_a_client_call_never_sees_a_hidden_row(
    provider: Provider, server: Server, server_url: str, client: duckdb.DuckDBPyConnection, condition: str
) -> None:
    provided = provider.make(HELD)
    provided.set_grants({"main.items": {"select": "cat = 'y'"}})
    server.add("d", provided)
    client.execute(f"ATTACH 'n6k://{server_url}' AS d (TYPE n6k, catalog 'd')")
    found = run_within(client, f"SELECT id FROM d.main.items WHERE {condition} ORDER BY id")
    assert found == FAILING_ON_THE_HIDDEN[condition]


@pytest.mark.parametrize("provider", ["functions"], indirect=True)
@pytest.mark.parametrize("condition", FAILING_ON_THE_HIDDEN)
async def test_each_condition_fails_on_the_hidden_row(provider: Provider, condition: str) -> None:
    server = await serving(provider.make(HELD), READ)
    async with server.session() as s:
        with pytest.raises(ValueError):
            await s.query(f"SELECT id FROM d.main.items WHERE {condition}")


async def test_run_gives_each_statement_its_result(provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session() as s:
        ran = await s.run(
            "BEGIN; SELECT id FROM d.main.items WHERE id = 1; DELETE FROM d.main.items WHERE id = 2; COMMIT"
        )
        assert ran[0] is None
        assert isinstance(ran[1], n6k_fusion.Rows)
        assert rows_of(ran[1]) == [(1,)]
        assert ran[2:] == [1, None]
    assert provider.stored() == [ROWS[0], ROWS[2]]


@pytest.mark.parametrize("provider", ["postgres"], indirect=True)
async def test_run_rolls_back_where_told(provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session() as s:
        await s.run("DELETE FROM d.main.items WHERE id = 1; ROLLBACK; DELETE FROM d.main.items WHERE id = 2; COMMIT")
    assert provider.stored() == [ROWS[0], ROWS[2]]


@pytest.mark.parametrize("provider", ["postgres"], indirect=True)
async def test_run_keeps_what_was_committed_before_an_error(provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session() as s:
        with pytest.raises(PermissionError):
            await s.run(
                "DELETE FROM d.main.items WHERE id = 1; COMMIT; DELETE FROM d.main.items; SELECT * FROM d.main.nothing"
            )
        with pytest.raises(ValueError, match="rolled back"):
            await s.run("SELECT 1")
        await s.run("ROLLBACK")
    assert provider.stored() == ROWS[1:]
