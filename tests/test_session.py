"""``session()``: what a connection keeps."""

import asyncio
import gc
import weakref
from collections.abc import Callable
from typing import Any

import duckdb
import pytest
import websockets
from helpers import EVERYTHING, HANGS_S, Cut, Hosting, Web, hello_frame, recv, run_within, wait_until
from helpers import client as plain_client
from n6k_fusion import CustomProvider, Event, PythonDatabase, Rows, Server, TextSession, context, session


def attached(url: str, *catalogs: str) -> duckdb.DuckDBPyConnection:
    con = plain_client()
    for catalog in catalogs or ("db",):
        con.execute(f"ATTACH 'n6k://{url}' AS {catalog} (TYPE n6k)")
    return con


def count() -> dict[str, list[int]]:
    session()["n"] = session().get("n", 0) + 1
    return {"n": [session()["n"]]}


async def count_later() -> dict[str, list[int]]:
    await asyncio.sleep(0)
    return count()


def test_kept_between_calls_of_one_client(database: PythonDatabase, server_url: str) -> None:
    database.rpc("count", count, returns={"n": int})
    database.rpc("later", count_later, returns={"n": int})
    database.table("t", count, returns={"n": int}, cache=False, on_insert=lambda rows: count())
    a, b = attached(server_url), attached(server_url)
    assert run_within(a, "SELECT * FROM db.count()") == [(1,)]
    assert run_within(a, "SELECT * FROM db.later()") == [(2,)]
    assert run_within(a, "SELECT * FROM db.t") == [(3,)]
    run_within(a, "INSERT INTO db.t VALUES (0)")
    assert run_within(a, "SELECT * FROM db.count()") == [(5,)]
    assert run_within(b, "SELECT * FROM db.count()") == [(1,)]


def test_async_provider(server: Server, server_url: str) -> None:
    saved: list[object] = []

    class Counted(CustomProvider):
        def tables(self) -> dict[str, Any]:
            return {"main.t": {"n": int}}

        async def scan(self, table: str, columns: list[str], filters: list[Any]) -> Any:
            return await count_later()

        async def insert(self, table: str, rows: Rows) -> None:
            saved.append((session()["n"], context()))

    server.add("c", Counted(grants=EVERYTHING))
    con = attached(server_url, "c")
    assert run_within(con, "SELECT * FROM c.t") == [(1,)]
    run_within(con, "INSERT INTO c.t VALUES (0)")
    assert saved == [(1, {})]


async def test_text_handler_shares_it(hosting: Hosting, database: PythonDatabase) -> None:
    async def on_text(text: TextSession, message: str) -> None:
        await text.send(f"{context()['sub']} {message} {count()['n'][0]}")

    async with websockets.connect(f"ws://{hosting(context={'sub': 'ann'}, on_text=on_text)}/ws") as ws:
        await ws.send(hello_frame("", ("crossing", "mcp")))
        await recv(ws)
        for n in (1, 2):
            await ws.send("hi")
            assert await asyncio.wait_for(ws.recv(), HANGS_S) == f"ann hi {n}"


class Thing:
    pass


async def test_gone_with_the_client_and_never_told(web: Web, through: Callable[[str], Cut]) -> None:
    things: list[weakref.ref[Thing]] = []
    events: list[Event] = []
    database, server = PythonDatabase(), Server(on_event=events.append)
    server.add("db", database)

    def keep() -> dict[str, list[int]]:
        session()["secret"] = thing = Thing()
        things.append(weakref.ref(thing))
        return {"n": [len(context())]}

    database.rpc("keep", keep, returns={"n": int})
    n = next(web.numbers)
    web.servers[n] = server
    cut = through(f"n6k://127.0.0.1:{web.port}/{n}")
    con = attached(cut.url.removeprefix("n6k://"))
    assert await asyncio.to_thread(run_within, con, "SELECT * FROM db.keep()") == [(0,)]
    assert things[0]() is not None
    cut.leave()
    await asyncio.to_thread(wait_until, lambda: any(event.kind == "connection" for event in events))
    await asyncio.to_thread(wait_until, lambda: gc.collect() >= 0 and things[0]() is None)
    assert events and all(event.context == {} and "secret" not in repr(event) for event in events)
    del web.servers[n]


def test_outside_a_callback_is_an_error() -> None:
    with pytest.raises(LookupError, match="session"):
        session()
