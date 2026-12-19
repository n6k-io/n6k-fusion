"""`Server.session`: SQL from the host, run as a client with its context would run it. Planning and what is refused is
tested in Rust: `crates/host-sql`."""

import asyncio
from typing import Any

import n6k_fusion
import pyarrow as pa
import pytest
from n6k_fusion import Event, PythonDatabase, Server
from providers import Provider, Row

ROWS: list[Row] = [(1, "ann", 1.0, "x"), (2, "bob", 2.0, "y"), (3, "cy", 3.0, "x")]
ALL = {"select": True, "insert": True, "update": True, "delete": True}
READ = {"select": True}


async def serving(provider: n6k_fusion.Provider, verbs: dict[str, bool] = ALL, **options: Any) -> Server:
    server = Server(**options)
    server.add("d", provider, grants={"main.items": verbs})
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
            await s.execute("UPDATE d.main.items SET price = 1 / (id - 2)")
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
    server.add("d", database, grants={"main.items": {"select": "owner = $sub"}})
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
        with pytest.raises(ValueError, match="memory"):
            await s.query("SELECT * FROM d.main.items")
