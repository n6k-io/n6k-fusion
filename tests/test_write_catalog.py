"""A `Write` may name any catalog open on its socket, as a plan's tables may."""

import copy
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
import websockets
from n6k_protocol import pack_frame

from n6k_fusion import Database, Server

from test_shared_transactions import Client
from test_updates import ROWS, Hooks
from test_wire import control_frame, hello, recv
from test_writes import ITEMS, Recorder

PLANS = Path(__file__).parent / "fixtures" / "plans"
DB, OTHER = 1, 2
FIRST_SEAM = 1 + (1 << 16)


def write_plan(name: str, catalog: str) -> str:
    plan = copy.deepcopy(json.loads((PLANS / f"{name}.json").read_text()))
    [write] = plan["relations"][0]["root"]["input"]["extensionSingle"]["input"].values()
    write["detail"]["catalog"] = catalog
    return json.dumps(plan)


class Table(Hooks):
    """``main.items`` with every hook."""

    def __init__(self, database: Database) -> None:
        super().__init__()
        self.insert = Recorder()
        database.table(
            "main.items",
            lambda: ROWS,
            primary_keys=("id",),
            on_insert=self.insert,
            on_update=self.update,
            on_delete=self.delete,
        )

    def untouched(self) -> bool:
        return not (self.insert.calls or self.updates or self.deletes)


@pytest.fixture
def own(database: Database) -> Table:
    return Table(database)


@pytest.fixture
def other(server: Server) -> Table:
    database = Database()
    table = Table(database)
    server.add("other", database)
    closed = Database(grants={"main.items": {"select": True}})
    Table(closed)
    server.add("read_only", closed)
    return table


@pytest.fixture
async def client(own: Table, other: Table, server_url: str) -> AsyncIterator[Client]:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        for ns, catalog in ((DB, "db"), (OTHER, "other")):
            await ws.send(pack_frame({"t": 15, "ns": ns, "catalog": catalog, "capabilities": ["catalog_plans"]}))
            assert (await recv(ws))[0]["t"] == 16
        yield Client(ws)


async def run(client: Client, link: tuple[int, int], plan: str) -> str | None:
    await client.control(link, f"PLAN\n0\n1\n0\n{plan}")
    return (await client.reply(link))[1]


async def insert(client: Client, link: tuple[int, int], catalog: str) -> str | None:
    rows = pa.record_batch(
        [pa.array([9], pa.int64()), pa.array(["n"]), pa.array([1.5]), pa.array(["x"])], names=["c0", "c1", "c2", "c3"]
    )
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, rows.schema) as writer:
        writer.write_batch(rows)
    await client.control(link, f"PLAN\n0\n1\n0\n{write_plan('insert', catalog)}")
    at: dict[str, Any] = {"ns": link[0], "link": link[1], "stream": FIRST_SEAM}
    await client.ws.send(pack_frame({"t": 24, **at, "fin": True}, control_frame("0 0 0 0") + sink.getvalue().to_pybytes()))
    await client.ws.send(pack_frame({"t": 25, **at}))
    return (await client.reply(link))[1]


async def test_update_and_delete_reach_the_named_catalog(client: Client, own: Table, other: Table) -> None:
    for plan in ("update", "delete"):
        link = await client.link(DB, plan)
        assert await run(client, link, write_plan(plan, "other")) is None
        assert await client.end(link, "COMMIT") is None
    assert own.untouched()
    assert len(other.updates) == 1 and len(other.deletes) == 1


async def test_insert_reaches_the_named_catalog(client: Client, own: Table, other: Table) -> None:
    link = await client.link(DB, "a")
    assert await insert(client, link, "other") is None
    assert await client.end(link, "COMMIT") is None
    assert own.untouched()
    assert other.insert.calls == [[{"id": 9, "name": "n", "price": 1.5, "cat": "x"}]]


@pytest.mark.parametrize("catalog", ["", "db"])
async def test_own_catalog_named_or_not(client: Client, own: Table, other: Table, catalog: str) -> None:
    link = await client.link(DB, "a")
    assert await insert(client, link, catalog) is None
    assert await client.end(link, "COMMIT") is None
    link = await client.link(DB, "b")
    assert await run(client, link, write_plan("update", catalog)) is None
    assert await client.end(link, "COMMIT") is None
    assert len(own.insert.calls) == 1 and len(own.updates) == 1 and other.untouched()


@pytest.mark.parametrize("catalog", ["read_only", "nope"])
@pytest.mark.parametrize("plan", ["insert", "update", "delete"])
async def test_catalog_not_open_is_refused(
    client: Client, own: Table, other: Table, server: Server, catalog: str, plan: str
) -> None:
    """Served or not: the socket has not opened it."""
    link = await client.link(DB, "a")
    error = await (insert(client, link, catalog) if plan == "insert" else run(client, link, write_plan(plan, catalog)))
    assert error and "n6k-fusion refuses" in error and catalog in error
    assert own.untouched() and other.untouched()


@pytest.mark.parametrize("plan", ["insert", "update", "delete"])
async def test_grants_of_the_named_catalog_apply(client: Client, own: Table, plan: str) -> None:
    await client.ws.send(pack_frame({"t": 15, "ns": 3, "catalog": "read_only", "capabilities": ["catalog_plans"]}))
    assert (await recv(client.ws))[0]["t"] == 16
    link = await client.link(DB, "a")
    error = await (
        insert(client, link, "read_only") if plan == "insert" else run(client, link, write_plan(plan, "read_only"))
    )
    assert error and "does not take" in error
    assert own.untouched()
