"""``Server.add`` opens a database on a thread: what clients and ``Server.wait_until_open`` are told of it."""

import asyncio
import threading
import time
from collections.abc import Callable, Iterator
from typing import Any

import duckdb
import pytest
import websockets
from helpers import EVERYTHING, connect, hello, recv, run_within, wait_until_open, warned
from n6k_fusion import CustomProvider, PythonDatabase, Server
from n6k_protocol import pack_frame

ACK, ERR, PENDING = 16, 17, 18


class Slow(CustomProvider):
    """Opens once it is let go, unless ``fails``."""

    def __init__(self, *, fails: str | None = None, grants: Any = EVERYTHING) -> None:
        super().__init__(grants=grants)
        self.fails = fails
        self.opened = 0
        self.started, self.go = threading.Event(), threading.Event()

    def tables(self) -> dict[str, Any]:
        self.started.set()
        assert self.go.wait(20)
        self.opened += 1
        if self.fails is not None:
            raise RuntimeError(self.fails)
        return {"main.items": {"id": int}}

    def scan(self, table: str, columns: list[str], filters: list[tuple[str, str, object]]) -> Any:
        return {"id": [1]}


@pytest.fixture
def slow() -> Iterator[Slow]:
    slow = Slow()
    yield slow
    slow.go.set()


def ids(client: duckdb.DuckDBPyConnection, table: str = "d.main.items") -> list[object]:
    return [row[0] for row in run_within(client, f"SELECT id FROM {table} ORDER BY id")]


async def asks(ws: Any, ns: int, name: str) -> dict[str, Any]:
    await ws.send(pack_frame({"t": 15, "ns": ns, "catalog": name, "capabilities": []}))
    return (await recv(ws))[0]


async def test_client_waits_for_the_one_it_opens(server: Server, server_url: str, slow: Slow) -> None:
    server.add("d", slow)
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        assert (await asks(ws, 1, "d"))["t"] == PENDING
        assert (await asks(ws, 2, "db"))["t"] == ACK
        slow.go.set()
        header = (await recv(ws))[0]
        assert (header["t"], header["ns"]) == (ACK, 1)


async def test_client_is_told_why_not(
    server: Server, server_url: str, slow: Slow, caplog: pytest.LogCaptureFixture
) -> None:
    slow.fails = "no luck"
    server.add("d", slow)
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        assert (await asks(ws, 1, "d"))["t"] == PENDING
        slow.go.set()
        waited, late = (await recv(ws))[0], await asks(ws, 1, "d")
    with pytest.raises(ValueError, match="no luck"):
        await server.wait_until_open()
    for header in (waited, late):
        assert (header["t"], header["exception_message"]) == (ERR, "d: RuntimeError: no luck")
    assert caplog.text.count("a database is not served: d: RuntimeError: no luck") == 1


async def test_excluded_client_cannot_tell(server: Server, host: str, slow: Slow) -> None:
    server.add("d", slow, include="$sub = 'hr'")
    async with websockets.connect(f"ws://{host}/ann/1/ws") as ws:
        await hello(ws)
        opening, nope = await asks(ws, 1, "d"), await asks(ws, 2, "nope")
    assert opening["t"] == nope["t"] == ERR
    assert opening["exception_message"].replace("named d", "") == nope["exception_message"].replace("named nope", "")


def test_all_are_opened_at_once(server: Server, host: str) -> None:
    every = [Slow(), Slow()]
    for name, one in zip(("d", "e"), every, strict=True):
        server.add(name, one)
    assert all(one.started.wait(5) for one in every)
    for one in every:
        one.go.set()
    wait_until_open(server)
    assert ids(connect(host, "ann/1")) == [1]


async def test_wait_until_open_waits_for_all_and_names_each_that_failed(
    server: Server, server_url: str, slow: Slow
) -> None:
    fails = Slow(fails="no luck")
    server.add("one", fails)
    server.add("two", slow)
    finalizing = asyncio.create_task(server.wait_until_open())
    fails.go.set()
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        told = await asks(ws, 1, "one")
        while told["t"] == PENDING:
            told = (await recv(ws))[0]
    assert told["t"] == ERR
    assert not finalizing.done()
    slow.go.set()
    with pytest.raises(ValueError) as failed:
        await finalizing
    assert str(failed.value) == "one: RuntimeError: no luck"
    misfit = Slow(grants={"main.nope": {"select": True}})
    misfit.go.set()
    server.add("three", misfit)
    with pytest.raises(ValueError, match=r"one: RuntimeError: no luck\nthree: main\.nope"):
        await server.wait_until_open()
    server.remove("one")
    server.remove("three")
    await server.wait_until_open()


async def test_wait_until_open_may_be_given_up(server: Server, slow: Slow) -> None:
    server.add("d", slow)
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(server.wait_until_open(), 0.05)
    slow.go.set()
    await server.wait_until_open()


def test_what_add_can_see_is_refused_there(server: Server, slow: Slow) -> None:
    server.add("d", slow)
    with pytest.raises(ValueError, match="already"):
        server.add("d", PythonDatabase())
    with pytest.raises(ValueError, match="include"):
        server.add("e", slow, include="$sub = ")
    with pytest.raises(ValueError, match="select"):
        server.add("e", slow, grants={"*": {"select": 3}})  # type: ignore[dict-item]
    assert list(server._databases) == ["db", "d"]


def test_removed_before_it_is_open(server: Server, host: str, slow: Slow, caplog: pytest.LogCaptureFixture) -> None:
    server.add("d", slow)
    assert slow.started.wait(5)
    server.remove("d")
    wait_until_open(server)
    server.add("d", items())
    slow.go.set()
    slow.set_grants(EVERYTHING)
    wait_until_open(server)
    assert ids(connect(host, "ann/1")) == [7]
    assert slow._backend.provided.database() is None and not warned(caplog)


def items() -> PythonDatabase:
    database = PythonDatabase()
    database.table("items", lambda: {"id": [7]})
    return database


def test_server_of_a_server_waits_for_it(server: Server, host: str, slow: Slow) -> None:
    inner = Server()
    inner.add("a", slow)
    server.add("d", inner.provider("a"), grants=EVERYTHING)
    slow.go.set()
    wait_until_open(server)
    assert ids(connect(host, "ann/1")) == [1]


def test_server_of_a_server_that_failed(server: Server, slow: Slow) -> None:
    inner = Server()
    slow.fails = "no luck"
    inner.add("a", slow)
    server.add("d", inner.provider("a"), grants=EVERYTHING)
    slow.go.set()
    with pytest.raises(ValueError, match="d: a: RuntimeError: no luck"):
        wait_until_open(server)
    with pytest.raises(ValueError, match="a: RuntimeError: no luck"):
        inner.set_grants("a", {})


def test_one_provider_of_two_servers(server: Server, host: str, slow: Slow) -> None:
    other = Server()
    for of in (other, server):
        of.add("d", slow)
    slow.go.set()
    for of in (other, server):
        wait_until_open(of)
    assert slow.opened == 1
    assert ids(connect(host, "ann/1")) == [1]


def test_change_made_while_it_opens_waits(server: Server, host: str, slow: Slow) -> None:
    server.add("d", slow)
    threading.Timer(0.1, slow.go.set).start()
    with pytest.raises(ValueError, match="nope"):
        slow.add_view("main.v", "SELECT nope FROM main.items")
    slow.add_view("main.v", "SELECT id + 1 AS id FROM main.items")
    assert ids(connect(host, "ann/1"), "d.main.v") == [2]


# Functions that tell the columns of their tables


def test_function_is_called_once_it_is_served(server: Server, host: str) -> None:
    database, calls = PythonDatabase(), []

    @database.table("items", primary_keys=["id"])
    def rows() -> dict[str, list[int]]:
        calls.append(threading.current_thread())
        return {"id": [1, 2]}

    rows.derive("main.twice")(lambda rows: {"id": [i * 2 for i in rows["id"]]})
    database.add_view("main.v", "SELECT id FROM main.twice", grants={"select": "id > 2"})
    assert calls == []
    server.add("d", database)
    wait_until_open(server)
    client = connect(host, "ann/1")
    assert (ids(client), ids(client, "d.main.twice"), ids(client, "d.main.v")) == ([1, 2], [2, 4], [4])
    assert len(calls) == 1 and calls[0] is not threading.current_thread()


def test_describe_calls_it_too() -> None:
    database = items()
    assert database.describe().tables == {"main.items": {"id": "BIGINT"}}


@pytest.mark.parametrize(
    "add, why",
    [
        (lambda db: db.table("t", lambda: 1 / 0), "main.t: ZeroDivisionError"),
        (lambda db: db.table("t", lambda: {"id": []}), "main.t: id: .*returns="),
        (lambda db: db.table("t", lambda: {"id": [1]}, primary_keys=["nope"]), "primary keys .*nope"),
        (lambda db: db.table("t", lambda: {"id": [1]}, grants={"select": "nope = 1"}), "main.t: .*nope"),
        (lambda db: db.add_view("v", "SELECT nope FROM items"), "main.v: .*nope"),
    ],
    ids=["raises", "no type", "primary key", "filter", "view"],
)
def test_what_is_wrong_with_them_is_told_when_it_is_served(
    server: Server, add: Callable[[PythonDatabase], object], why: str
) -> None:
    database = items()
    add(database)
    server.add("d", database)
    with pytest.raises(ValueError, match=f"(?s)^d: .*{why}"):
        wait_until_open(server)


def test_what_needs_no_columns_is_refused_at_once() -> None:
    database = items()
    with pytest.raises(ValueError, match="main.items is already registered"):
        database.table("items", lambda: {"id": [1]})
    with pytest.raises(ValueError, match="main.items is already registered"):
        database.table("items", lambda: {"id": [1]}, returns={"id": int})
    with pytest.raises(ValueError, match="no on_insert"):
        database.table("t", lambda: {"id": [1]}, grants={"insert": True})


def test_failed_function_is_called_again_for_another_server() -> None:
    results: list[Any] = [None, {"id": [1]}]
    database = PythonDatabase()
    database.table("t", lambda: results.pop(0))
    first, second = Server(), Server()
    first.add("d", database)
    with pytest.raises(ValueError, match="main.t"):
        wait_until_open(first)
    second.add("d", database)
    wait_until_open(second)


def test_function_that_adds_a_table(server: Server, host: str) -> None:
    database = PythonDatabase()

    def rows() -> dict[str, list[int]]:
        database.table("more", lambda: {"id": [3]})
        return {"id": [1]}

    database.table("items", rows)
    server.add("d", database)
    wait_until_open(server)
    assert ids(connect(host, "ann/1"), "d.main.more") == [3]


@pytest.mark.integration
def test_slow_database_does_not_time_a_client_out(server: Server, host: str, slow: Slow) -> None:
    """Longer than a client waits without being told to go on."""
    server.add("d", slow)
    since = time.monotonic()
    threading.Timer(8, slow.go.set).start()
    assert ids(connect(host, "ann/1")) == [1]
    assert time.monotonic() - since >= 8


def test_postgres_in_a_blocked_network_is_not_reached(server: Server) -> None:
    from helpers import PG
    from n6k_fusion import Postgres

    provider = Postgres(**PG, sslmode="disable", grants=EVERYTHING, block_networks=["127.0.0.0/8", "::1/128"])
    with pytest.raises(ValueError, match="blocked network"):
        server.add("d", provider)
        wait_until_open(server)


def test_n6k_remote_in_a_blocked_network_is_not_reached(server: Server) -> None:
    from n6k_fusion import N6kRemote

    remote = N6kRemote("n6k://127.0.0.1:1", block_networks=["127.0.0.0/8"])
    with pytest.raises(ValueError, match="blocked network"):
        server.add("d", remote.provider("src", grants=EVERYTHING))
        wait_until_open(server)
