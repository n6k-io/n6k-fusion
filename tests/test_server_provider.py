"""``Server.provider``: what one server serves, served by another."""

import asyncio
import gc
import logging
import time
import weakref
from collections.abc import Callable
from typing import Any

import duckdb
import psycopg
import pyarrow as pa
import pytest
import websockets
from helpers import EVERYTHING, ITEMS, add_postgres, connect, hello, recv, run_within, wait_until_open
from n6k_fusion import CustomProvider, PythonDatabase, Rows, Server, context
from n6k_protocol import pack_frame
from providers import PROVIDERS, Grants, Provider, Row, table_of

ROWS: list[Row] = [(1, "ann", 1.0, "x"), (2, "bob", 2.0, "y"), (3, "ann", 3.0, "y")]
READ: Grants = {"main.items": {"select": True}}


def ids(client: duckdb.DuckDBPyConnection, table: str = "d.main.items") -> list[object]:
    return [row[0] for row in run_within(client, f"SELECT id FROM {table} ORDER BY id")]


def tables(client: duckdb.DuckDBPyConnection) -> list[object]:
    found = run_within(client, "SELECT table_name FROM duckdb_tables() WHERE database_name = 'd' ORDER BY 1")
    return [row[0] for row in found]


def assert_eventually_equals(value: Callable[[], object], expected: object) -> None:
    """The client drops what it knew when the server's notice reaches it."""
    deadline = time.monotonic() + 5
    while value() != expected:
        assert time.monotonic() < deadline, value()
        time.sleep(0.02)


def items(rows: list[Row] = ROWS) -> PythonDatabase:
    functions = PythonDatabase()
    functions.table("main.items", lambda: table_of(rows), primary_keys=["id"])
    return functions


def test_three_servers_narrow_the_same_rows(server: Server, host: str) -> None:
    first, second = Server(), Server()
    first.add("a", items(), grants={"main.items": {"select": "name = $sub"}})
    second.add("b", first.provider("a"), grants={"main.items": {"select": "cat = 'y'"}})
    server.add("d", second.provider("b"), grants={"*": {"select": "id < 4"}})
    assert ids(connect(host, "ann/1")) == [3]
    assert ids(connect(host, "bob/1")) == [2]


def test_table_the_inner_server_does_not_grant(server: Server) -> None:
    inner = Server()
    inner.add("a", items(), grants={})
    with pytest.raises(ValueError, match="main.items"):
        server.add("d", inner.provider("a"), grants=READ)
        wait_until_open(server)


async def listed(host: str, path: str) -> list[str]:
    async with websockets.connect(f"ws://{host}/{path}") as ws:
        await hello(ws)
        await ws.send(pack_frame({"t": 1, "id": 1, "op": 19}))
        return (await recv(ws))[0]["catalogs"]  # type: ignore[no-any-return]


async def test_both_includes_hold(server: Server, host: str) -> None:
    first, second = Server(), Server()
    first.add("a", items(), grants=READ, include="$sub = 'ann' OR $sub = 'bob' -- staff")
    second.add("b", first.provider("a"), grants=READ)
    server.add("d", second.provider("b"), grants=READ, include="$tenant = 1")
    there = [path for path in ("ann/1/ws", "bob/2/ws", "cy/1/ws", "anon/ws") if "d" in await listed(host, path)]
    assert there == ["ann/1/ws"]


class Later(CustomProvider):
    """Async, and told the context."""

    def __init__(self) -> None:
        super().__init__(grants=EVERYTHING)
        self.inserted: list[dict[str, Any]] = []

    def tables(self) -> dict[str, pa.Schema]:
        return {"main.items": ITEMS}

    async def scan(self, table: str, columns: list[str], filters: list[tuple[str, str, object]]) -> pa.Table:
        await asyncio.sleep(0)
        return table_of([(1, str(context()["sub"]), 1.0, "x")]).select(columns)

    async def insert(self, table: str, rows: Rows) -> None:
        await asyncio.sleep(0)
        self.inserted += rows.to_pylist()


def test_async_provider_of_a_server_that_never_serves(server: Server, host: str) -> None:
    later, first, second = Later(), Server(), Server()
    first.add("a", later)
    second.add("b", first.provider("a"), grants=EVERYTHING)
    server.add("d", second.provider("b"), grants=EVERYTHING)
    client = connect(host, "ann/1")
    assert run_within(client, "SELECT name FROM d.main.items") == [("ann",)]
    client.execute("BEGIN")
    run_within(client, "INSERT INTO d.main.items VALUES (2, 'bob', 2.0, 'x')")
    server.remove("d")
    client.execute("COMMIT")
    assert [row["id"] for row in later.inserted] == [2]


def test_rpc(server: Server, host: str) -> None:
    functions, inner = PythonDatabase(), Server()
    for name in ("one", "two"):
        functions.rpc(f"main.{name}", lambda: table_of(ROWS), returns=ITEMS)
    inner.add("a", functions, grants={"main.one": {"call": True}})
    server.add("d", inner.provider("a"), grants={"*": {"call": True}})
    client = connect(host, "ann/1")
    assert len(run_within(client, "SELECT * FROM d.one()")) == 3
    with pytest.raises(duckdb.Error, match="two"):
        run_within(client, "SELECT * FROM d.two()")


# Changes


def test_changes_reach_attached_clients(server: Server, host: str) -> None:
    functions, first, second = items(), Server(), Server()
    first.add("a", functions, grants={"*": {"select": True}})
    second.add("b", first.provider("a"), grants={"*": {"select": True}})
    server.add("d", second.provider("b"), grants={"*": {"select": "id > 1"}})
    client = connect(host, "ann/1")
    assert tables(client) == ["items"]
    functions.table("main.more", lambda: table_of(ROWS))
    assert_eventually_equals(lambda: tables(client), ["items", "more"])
    assert ids(client, "d.main.more") == [2, 3]


def test_table_that_does_not_fit_an_outer_grant_is_added_nowhere(server: Server, host: str) -> None:
    functions, inner = items(), Server()
    inner.add("a", functions, grants={"*": {"select": True}})
    server.add("d", inner.provider("a"), grants={"*": {"select": "id > 1"}})
    with pytest.raises(ValueError, match="main.misfit"):
        functions.table("main.misfit", lambda: pa.table({"name": ["a"]}))
    other = Server()
    other.add("d", inner.provider("a"), grants={"*": {"select": True}})
    with pytest.raises(ValueError, match="main.misfit"):
        other.set_grants("d", {"main.misfit": {"select": True}})
    assert tables(connect(host, "ann/1")) == ["items"]


def test_inner_grants_change(server: Server, host: str, caplog: pytest.LogCaptureFixture) -> None:
    inner = Server()
    inner.add("a", items(), grants=READ)
    server.add("d", inner.provider("a"), grants={"main.items": {"select": "id > 1"}})
    client = connect(host, "ann/1")
    assert ids(client) == [2, 3]
    inner.set_grants("a", {"main.items": {"select": "name = 'ann'"}})
    assert ids(client) == [3]
    with caplog.at_level(logging.WARNING):
        inner.set_grants("a", {})
    assert "main.items" in caplog.text
    with pytest.raises(duckdb.Error):
        ids(client)
    inner.set_grants("a", READ)
    assert_eventually_equals(lambda: tables(client), ["items"])
    assert ids(client) == [2, 3]


def test_bad_inner_grants_change_nothing(server: Server, host: str) -> None:
    inner = Server()
    inner.add("a", items(), grants={"main.items": {"select": "id > 2"}})
    server.add("d", inner.provider("a"), grants=READ)
    with pytest.raises(ValueError, match="nope"):
        inner.set_grants("a", {"main.items": {"select": "nope = 1"}})
    assert ids(connect(host, "ann/1")) == [3]


def test_inner_removal(server: Server, host: str) -> None:
    first, second = Server(), Server()
    first.add("a", items(), grants=READ)
    provider = first.provider("a")
    second.add("b", provider, grants=READ)
    server.add("d", second.provider("b"), grants=READ)
    server.add("e", provider, grants=READ)
    client = connect(host, "ann/1")
    assert ids(client) == [1, 2, 3]
    first.remove("a")
    with pytest.raises(duckdb.Error, match="no database named d"):
        ids(client)
    for gone, name in ((server, "d"), (server, "e"), (second, "b")):
        with pytest.raises(ValueError, match=f"no database named {name} is served"):
            gone.remove(name)
    with pytest.raises(ValueError, match="the server it is of no longer serves a"):
        server.add("d", provider, grants=READ)
        wait_until_open(server)
    server.remove("d")
    first.add("a", items(), grants=READ)
    server.add("d", first.provider("a"), grants=READ)
    wait_until_open(server)
    assert ids(client) == [1, 2, 3]


def test_outer_removal_leaves_the_inner(server: Server, host: str) -> None:
    inner = Server()
    inner.add("a", items(), grants=READ)
    server.add("d", inner.provider("a"), grants=READ)
    server.remove("d")
    server.add("d", inner.provider("a"), grants=READ)
    assert ids(connect(host, "ann/1")) == [1, 2, 3]


def test_sync_through_a_server_the_host_let_go_of(server: Server, host: str, admin: psycopg.Connection) -> None:
    inner = Server()
    postgres = add_postgres(inner, "a", public__users={"select": "tenant = 1"})
    server.add("d", inner.provider("a"), grants={"*": {"select": True}})
    del inner
    gc.collect()
    client = connect(host, "ann/1")
    assert ids(client, "d.public.users") == [1, 3]
    admin.execute("ALTER TABLE public.users ADD COLUMN age integer DEFAULT 30")
    postgres.sync()
    assert_eventually_equals(lambda: len(run_within(client, "SELECT * FROM d.public.users LIMIT 1")[0]), 4)
    assert ids(client, "d.public.users") == [1, 3]


def test_servers_are_collected() -> None:
    inner, outer = Server(), Server()
    inner.add("a", items(), grants=READ)
    outer.add("d", inner.provider("a"), grants=READ)
    gone = weakref.ref(inner), weakref.ref(outer)
    gc.disable()
    try:
        del inner, outer
        assert_eventually_equals(lambda: [ref() for ref in gone], [None, None])
    finally:
        gc.enable()


def test_unknown_name() -> None:
    with pytest.raises(ValueError, match="nope"):
        Server().provider("nope")


@pytest.mark.parametrize("kind", ["functions", "postgres"])
def test_transaction(kind: str, server: Server, host: str, reset_postgres: None) -> None:
    provider: Provider = PROVIDERS[kind]()
    inner = Server()
    inner.add("a", provider.make(ROWS), grants=EVERYTHING)
    server.add("d", inner.provider("a"), grants={"main.items": {"select": True, "insert": True}})
    client = connect(host, "ann/1")
    for end, stored in (("ROLLBACK", 3), ("COMMIT", 4)):
        client.execute("BEGIN")
        run_within(client, "INSERT INTO d.main.items VALUES (4, 'dee', 4.0, 'x')")
        client.execute(end)
        assert len(provider.stored()) == stored
