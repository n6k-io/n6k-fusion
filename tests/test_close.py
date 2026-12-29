"""``Server.close`` and ``N6kRemote.close``. The web server of these tests has an event loop of its own, on a thread: a
client's is not the one that closes, but where a test says so."""

import asyncio
import threading
from collections.abc import Callable
from typing import Any

import duckdb
import psycopg
import pytest
import websockets
from helpers import (
    EVERYTHING,
    PG,
    Web,
    add_postgres,
    assert_eventually_equals,
    connect,
    hello,
    hello_frame,
    recv,
    run_within,
    settles,
)
from n6k_fusion import N6kRemote, Postgres, PythonDatabase, Rows, Server
from starlette.websockets import WebSocket

CLOSED = "the server is closed"


def items(id: int = 1, **options: Any) -> PythonDatabase:
    grants = {"select": True, "insert": "on_insert" in options}
    database = PythonDatabase()
    database.table("items", lambda: {"id": [id]}, returns={"id": int}, grants=grants, **options)
    return database


async def ids(server: Server) -> list[dict[str, object]]:
    async with server.session() as session:
        return (await session.query("SELECT id FROM d.main.items")).to_pylist()


def connections(admin: psycopg.Connection) -> set[int]:
    found = admin.execute(
        "SELECT pid FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()"
        " AND backend_type = 'client backend'"
    )
    return {row[0] for row in found.fetchall()}


# Clients


def test_client_is_disconnected(server: Server, host: str, web: Web) -> None:
    server.add("d", items())
    client = connect(host, "ann/1")
    assert run_within(client, "SELECT id FROM d.main.items") == [(1,)]
    asyncio.run(server.close())
    web.wait_until_clients_left(host)
    with pytest.raises(duckdb.Error):
        run_within(client, "SELECT id FROM d.main.items")


async def test_socket_is_closed_as_going_away(server: Server, host: str) -> None:
    async with websockets.connect(f"ws://{host}/ws") as greeted, websockets.connect(f"ws://{host}/ws") as silent:
        await hello(greeted)
        await server.close()
        for ws in (greeted, silent):
            with pytest.raises(websockets.ConnectionClosed) as closed:
                while True:
                    await recv(ws)
            assert closed.value.rcvd is not None and closed.value.rcvd.code == 1001


@pytest.mark.parametrize("is_greeted", [True, False])
async def test_client_on_the_loop_that_closes(is_greeted: bool) -> None:
    messages: list[dict[str, Any]] = [{"type": "websocket.connect"}]
    if is_greeted:
        messages.append({"type": "websocket.receive", "bytes": hello_frame()})
    waits, sent = asyncio.Event(), []

    async def receive() -> dict[str, Any]:
        if not messages:
            waits.set()
            await asyncio.Event().wait()
        return messages.pop(0)

    async def send(message: Any) -> None:
        sent.append(message)

    server = Server()
    handling = asyncio.create_task(server.handle(WebSocket({"type": "websocket"}, receive, send)))
    await waits.wait()
    await server.close()
    await asyncio.wait_for(handling, 5)
    assert (sent[-1]["type"], sent[-1]["code"]) == ("websocket.close", 1001)


async def test_host_that_cancels_a_client_is_told_so() -> None:
    waits = asyncio.Event()

    async def receive() -> dict[str, Any]:
        waits.set()
        await asyncio.Event().wait()
        raise AssertionError

    async def send(message: object) -> None:
        pass

    server = Server()
    handling = asyncio.create_task(server.handle(WebSocket({"type": "websocket"}, receive, send)))
    await waits.wait()
    handling.cancel()
    with pytest.raises(asyncio.CancelledError):
        await handling


def test_open_transaction_is_rolled_back(admin: psycopg.Connection, server: Server, host: str) -> None:
    add_postgres(server, "d", public__users={"select": True, "insert": True})
    client = connect(host, "ann/1")
    client.execute("BEGIN")
    run_within(client, "INSERT INTO d.public.users VALUES (9, 'ida', 1)")
    asyncio.run(server.close())
    assert settles(admin)
    assert admin.execute("SELECT count(*) FROM public.users").fetchone() == (3,)


def test_commit_under_way_is_saved(server: Server, host: str) -> None:
    begun, go, saved = threading.Event(), threading.Event(), threading.Event()

    def insert(rows: Rows) -> None:
        begun.set()
        assert go.wait(20)
        saved.set()

    server.add("d", items(on_insert=insert))
    client = connect(host, "ann/1")

    def write() -> None:
        try:
            client.execute("INSERT INTO d.main.items VALUES (2)")
        except duckdb.Error:
            pass

    writing = threading.Thread(target=write)
    writing.start()
    assert begun.wait(10)
    asyncio.run(server.close())
    go.set()
    assert saved.wait(10)
    writing.join(10)
    assert not writing.is_alive()


# Host sessions


async def test_host_session_is_rolled_back_and_refused(server: Server) -> None:
    written: list[object] = []
    server.add("d", items(on_insert=lambda rows: written.append(rows.to_pylist())))
    await server.wait_until_open()
    session = server.session()
    await session.execute("INSERT INTO d.main.items VALUES (2)")
    await server.close()
    for work in (session.commit, lambda: session.query("SELECT 1"), lambda: session.execute("DELETE FROM d.items")):
        with pytest.raises(RuntimeError, match=CLOSED):
            await work()
    await session.close()
    assert written == []


async def test_statement_of_a_host_session_is_stopped(admin: psycopg.Connection, server: Server) -> None:
    add_postgres(server, "d", public__users={"select": True, "update": True})
    await server.wait_until_open()
    admin.execute("BEGIN")
    admin.execute("UPDATE public.users SET tenant = 5")
    session = server.session()
    waiting = asyncio.create_task(session.execute("UPDATE d.public.users SET tenant = 6"))
    async with asyncio.timeout(10):
        while admin.execute("SELECT count(*) FROM pg_locks WHERE NOT granted").fetchone() == (0,):
            await asyncio.sleep(0.02)
        await server.close()
        with pytest.raises(RuntimeError, match=CLOSED):
            await waiting
    admin.execute("COMMIT")
    assert settles(admin)
    assert admin.execute("SELECT DISTINCT tenant FROM public.users").fetchall() == [(5,)]


# What it serves


@pytest.mark.parametrize("by_way_of_another", [False, True])
def test_postgres_connections_are_let_go_of(admin: psycopg.Connection, by_way_of_another: bool) -> None:
    before = connections(admin)
    inner, outer = Server(), Server()
    # Held, as a host may: what is closed does not wait to be collected.
    provider: Any = Postgres(**PG, sslmode="disable", tables=["public.users"], grants=EVERYTHING)
    inner.add("d", provider)
    if by_way_of_another:
        provider = provider, inner.provider("d")
        outer.add("d", provider[1])

    async def used_and_closed() -> None:
        await inner.wait_until_open()
        await outer.wait_until_open()
        async with (outer if by_way_of_another else inner).session() as session:
            await session.query("SELECT * FROM d.public.users")
        assert connections(admin) - before
        await inner.close()

    asyncio.run(used_and_closed())
    assert_eventually_equals(lambda: connections(admin) - before, set())
    assert provider is not None


async def test_provider_of_another_server_goes_on(server: Server) -> None:
    provider, other = items(), Server()
    server.add("d", provider)
    other.add("d", provider)
    await server.wait_until_open()
    await other.wait_until_open()
    await server.close()
    assert await ids(other) == [{"id": 1}]
    await other.close()
    again = Server()
    again.add("d", provider)
    await again.wait_until_open()
    assert await ids(again) == [{"id": 1}]


async def test_closed_while_it_opens(server: Server) -> None:
    started, go = threading.Event(), threading.Event()

    def slow() -> dict[str, list[int]]:
        started.set()
        assert go.wait(20)
        return {"id": [1]}

    database = PythonDatabase()
    database.table("items", slow)
    server.add("d", database)
    assert await asyncio.to_thread(started.wait, 5)
    await asyncio.wait_for(server.close(), 5)
    go.set()
    await asyncio.to_thread(database.set_grants, EVERYTHING)
    assert database._backend.provided.database() is None


async def test_each_removal_is_told_once() -> None:
    told: list[tuple[str, str]] = []
    server = Server(on_change=lambda change: told.append((change.kind, change.name)))
    server.add("d", items())
    await server.wait_until_open()
    await server.close()
    await server.close()
    async with asyncio.timeout(5):
        while len(told) < 2:
            await asyncio.sleep(0.01)
    assert told == [("opened", "d"), ("removed", "d")]


# Once closed


async def test_nothing_is_taken_up_once_closed(server: Server) -> None:
    async def unasked(*_: object) -> Any:
        raise AssertionError("a closed server speaks to no one")

    async with server as entered:
        assert entered is server
    with pytest.raises(RuntimeError, match=CLOSED):
        server.add("d", items())
    with pytest.raises(RuntimeError, match=CLOSED):
        await server.replace("db", items())
    with pytest.raises(RuntimeError, match=CLOSED):
        server.session()
    with pytest.raises(RuntimeError, match=CLOSED):
        await server.handle(WebSocket({"type": "websocket"}, unasked, unasked))
    await server.wait_until_open()


# Remotes


async def test_remote_lets_go_of_its_connections(
    server: Server, remote_hosts: Callable[[Server], str], web: Web
) -> None:
    far = Server()
    far.add("src", items())
    url = remote_hosts(far)
    remote = N6kRemote(url)
    provider = remote.provider("src", grants=EVERYTHING)
    server.add("d", provider)
    await server.wait_until_open()
    assert await ids(server) == [{"id": 1}]
    remote.close()
    remote.close()
    await asyncio.to_thread(web.wait_until_clients_left, url)
    with pytest.raises(ValueError, match="cannot be reached"):
        await ids(server)
    server.add("e", remote.provider("src", grants=EVERYTHING))
    with pytest.raises(ValueError, match="it is closed"):
        await server.wait_until_open()


async def test_closed_remote_is_not_tried_again(
    server: Server, remote_hosts: Callable[[Server], str], caplog: pytest.LogCaptureFixture
) -> None:
    far = Server()
    far.add("src", items())
    remote = N6kRemote(remote_hosts(far))
    server.add("d", remote.provider("src", grants=EVERYTHING))
    await server.wait_until_open()
    far.remove("src")
    async with asyncio.timeout(5):
        while not (retrying := [t for t in threading.enumerate() if t.name == "n6k-retry"]):
            await asyncio.sleep(0.01)
    remote.close()
    for thread in retrying:
        await asyncio.to_thread(thread.join, 5)
        assert not thread.is_alive()
