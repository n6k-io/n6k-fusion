"""``Server.add`` opens a database on a thread: what clients and ``Server.wait_until_open`` are told of it."""

import asyncio
import threading
import time
from collections.abc import Callable, Iterator
from typing import Any

import duckdb
import pytest
import websockets
from helpers import EVERYTHING, Slow, connect, hello, items, recv, run_within, wait_until_open, warned
from n6k_fusion import PythonDatabase, Server
from n6k_protocol import pack_frame

ACK, ERR, PENDING = 16, 17, 18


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


def test_server_of_a_server_waits_for_it(server: Server, host: str, slow: Slow) -> None:
    inner = Server()
    inner.add("a", slow)
    server.add("d", inner.provider("a"))
    slow.go.set()
    wait_until_open(server)
    assert ids(connect(host, "ann/1")) == [1]


def test_server_of_a_server_that_failed(server: Server, slow: Slow) -> None:
    inner = Server()
    slow.fails = "no luck"
    inner.add("a", slow)
    server.add("d", inner.provider("a"))
    slow.go.set()
    with pytest.raises(ValueError, match="d: a: RuntimeError: no luck"):
        wait_until_open(server)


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
        slow.set_grants({"main.nope": {"select": True}})
    slow.set_grants({"main.items": {"select": "id > 1"}})
    assert ids(connect(host, "ann/1")) == []


# Replacing


async def until(event: threading.Event) -> None:
    assert await asyncio.to_thread(event.wait, 5)


async def host_ids(server: Server) -> list[int]:
    async with server.session() as session:
        return [row["id"] for row in (await session.query("SELECT id FROM d.main.items")).to_pylist()]


async def client_ids(client: duckdb.DuckDBPyConnection) -> list[object]:
    return await asyncio.to_thread(ids, client)


async def test_statements_go_on_while_it_is_replaced(server: Server, host: str, slow: Slow) -> None:
    server.add("d", items())
    client = await asyncio.to_thread(connect, host, "ann/1")
    replacing = asyncio.create_task(server.replace("d", slow))
    await until(slow.started)
    assert await client_ids(client) == [7] and await host_ids(server) == [7]
    assert not replacing.done()
    slow.go.set()
    await replacing
    assert await client_ids(client) == [1] and await host_ids(server) == [1]
    await server.wait_until_open()


@pytest.mark.parametrize(
    "provider, why",
    [
        (Slow(fails="no luck"), "d: RuntimeError: no luck"),
        (Slow(grants={"main.nope": {"select": True}}), "d: main.nope"),
    ],
    ids=["does not open", "grants do not fit"],
)
async def test_one_that_cannot_replace_changes_nothing(server: Server, host: str, provider: Slow, why: str) -> None:
    server.add("d", items())
    client = await asyncio.to_thread(connect, host, "ann/1")
    provider.go.set()
    with pytest.raises(ValueError, match=why):
        await server.replace("d", provider)
    assert await client_ids(client) == [7]
    await server.wait_until_open()


async def test_bad_include_is_refused_before_it_opens(server: Server, slow: Slow) -> None:
    server.add("d", items())
    with pytest.raises(ValueError, match="include"):
        await server.replace("d", slow, include="$sub = ")
    assert not slow.started.is_set()


async def test_replacing_what_is_not_served(server: Server, slow: Slow) -> None:
    with pytest.raises(ValueError, match="nope"):
        await server.replace("nope", slow)
    assert not slow.started.is_set()


async def test_replacing_that_is_given_up_does_not_happen(server: Server, slow: Slow) -> None:
    server.add("d", items())
    await server.wait_until_open()
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(server.replace("d", slow), 0.05)
    slow.go.set()
    # Waits for it to have been given up.
    await asyncio.to_thread(slow.set_grants, EVERYTHING)
    assert slow.opened == 1 and slow._backend.provided.database() is None
    assert await host_ids(server) == [7]
    await server.replace("d", slow)
    assert await host_ids(server) == [1]


@pytest.mark.parametrize("is_added_again", [False, True])
async def test_removed_while_it_is_replaced(server: Server, slow: Slow, is_added_again: bool) -> None:
    server.add("d", items())
    replacing = asyncio.create_task(server.replace("d", slow))
    await until(slow.started)
    server.remove("d")
    if is_added_again:
        server.add("d", items())
    slow.go.set()
    with pytest.raises(ValueError, match="d was removed"):
        await replacing
    await server.wait_until_open()
    if is_added_again:
        assert await host_ids(server) == [7]


async def test_replaced_while_it_opens(server: Server, server_url: str, slow: Slow) -> None:
    server.add("d", slow)
    waiting = asyncio.create_task(server.wait_until_open())
    await until(slow.started)
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        assert (await asks(ws, 1, "d"))["t"] == PENDING
        await asyncio.wait_for(server.replace("d", items()), 5)
        assert (await recv(ws))[0]["t"] == ACK
    await asyncio.wait_for(waiting, 5)
    assert await host_ids(server) == [7]
    slow.go.set()
    await asyncio.to_thread(slow.set_grants, EVERYTHING)
    assert slow.opened == 1 and slow._backend.provided.database() is None
    assert await host_ids(server) == [7]


async def test_one_that_fails_is_replaced_while_it_opens(
    server: Server, slow: Slow, caplog: pytest.LogCaptureFixture
) -> None:
    slow.fails = "no luck"
    server.add("d", slow)
    await until(slow.started)
    await asyncio.wait_for(server.replace("d", items()), 5)
    slow.go.set()
    with slow._backend.locked():
        pass
    await server.wait_until_open()
    assert await host_ids(server) == [7] and not warned(caplog)


async def test_one_that_cannot_replace_leaves_what_opens(server: Server, slow: Slow) -> None:
    server.add("d", slow)
    fails = Slow(fails="no luck")
    fails.go.set()
    with pytest.raises(ValueError, match="d: RuntimeError: no luck"):
        await asyncio.wait_for(server.replace("d", fails), 5)
    slow.go.set()
    await server.wait_until_open()
    assert await host_ids(server) == [1]


async def test_server_of_a_server_whose_opening_is_replaced(server: Server, slow: Slow) -> None:
    inner = Server()
    inner.add("a", slow)
    server.add("d", inner.provider("a"))
    await until(slow.started)
    await asyncio.wait_for(inner.replace("a", items()), 5)
    await asyncio.wait_for(server.wait_until_open(), 5)
    assert await host_ids(server) == [7]
    await inner.replace("a", ready())
    assert await host_ids(server) == [1]


def ready() -> Slow:
    slow = Slow()
    slow.go.set()
    return slow


async def test_one_that_failed_is_replaced(server: Server, host: str, slow: Slow) -> None:
    slow.fails = "no luck"
    slow.go.set()
    server.add("d", slow)
    with pytest.raises(ValueError, match="no luck"):
        await server.wait_until_open()
    await server.replace("d", items())
    await server.wait_until_open()
    assert await client_ids(await asyncio.to_thread(connect, host, "ann/1")) == [7]


async def test_later_replacement_wins(server: Server, slow: Slow) -> None:
    server.add("d", ready())
    first = asyncio.create_task(server.replace("d", slow))
    await until(slow.started)
    await asyncio.wait_for(server.replace("d", items()), 5)
    assert not first.done()
    slow.go.set()
    with pytest.raises(ValueError, match="d: .*superseded"):
        await first
    assert await host_ids(server) == [7]


async def test_earlier_replacement_goes_on_if_the_later_fails(server: Server, slow: Slow) -> None:
    server.add("d", items())
    first = asyncio.create_task(server.replace("d", slow))
    await until(slow.started)
    fails = Slow(fails="no luck")
    fails.go.set()
    with pytest.raises(ValueError, match="no luck"):
        await server.replace("d", fails)
    slow.go.set()
    await first
    assert await host_ids(server) == [1]


async def test_replaced_by_itself(server: Server) -> None:
    database = items()
    server.add("d", database)
    await server.replace("d", database)
    database.table("more", lambda: {"id": [3]})
    async with server.session() as session:
        assert (await session.query("SELECT id FROM d.main.more")).to_pylist() == [{"id": 3}]


# Functions that tell the columns of their tables


def test_function_is_called_once_it_is_served(server: Server, host: str) -> None:
    database, calls = PythonDatabase(), []

    @database.table("items", primary_keys=["id"])
    def rows() -> dict[str, list[int]]:
        calls.append(threading.current_thread())
        return {"id": [1, 2]}

    rows.derive("main.twice")(lambda rows: {"id": [i * 2 for i in rows["id"]]})
    assert calls == []
    server.add("d", database)
    wait_until_open(server)
    client = connect(host, "ann/1")
    assert (ids(client), ids(client, "d.main.twice")) == ([1, 2], [2, 4])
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
    ],
    ids=["raises", "no type", "primary key", "filter"],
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
