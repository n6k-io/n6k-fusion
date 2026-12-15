"""SECURITY.md: frames and plans no n6k client would send. `test_security.py` has those a plan's relations can do."""

import asyncio
import io
import json
import random
import threading
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
import websockets
from n6k_protocol import pack_frame

from n6k_fusion import Database

import plans
from isolated import Isolated
from providers import InPostgres, pg_tables  # noqa: F401  (pg_tables is a fixture)
from test_security import assert_refused, run_plan, secret_file, with_read  # noqa: F401  (secret_file is a fixture)
from test_shared_transactions import Client
from test_wire import RECV_TIMEOUT_S, SCAN_ITEMS, SCAN_PLAN, control_frame, hello, open_ns, recv
from test_write_catalog import FIRST_SEAM, insert, run, write_plan

MB = 1 << 20


@pytest.fixture
def served(database: Database) -> Database:
    database.table("main.items", lambda: SCAN_ITEMS, primary_keys=["id"], on_insert=lambda rows: None)
    return database


@pytest.fixture
def isolated() -> Iterator[Isolated]:
    with Isolated() as server:
        yield server


@asynccontextmanager
async def speaking(url: str) -> AsyncIterator[Client]:
    async with websockets.connect(f"ws://{url}/ws", max_size=None) as ws:
        await hello(ws)
        await open_ns(ws)
        yield Client(ws)


async def still_serves(url: str) -> None:
    end, _ = await run_plan(url, SCAN_PLAN)
    assert "exception_message" not in end, end


async def ending(client: Client, link: tuple[int, int]) -> str | None:
    """The error that ends `link`."""
    while True:
        header, _ = await recv(client.ws)
        if header["t"] == 23:
            assert (header["ns"], header["link"]) == link
            return header.get("exception_message")


# A plan's keys may be spelled either way


async def test_snake_case_table_is_checked(served: Database, server_url: str) -> None:
    for name in ("items", "nope"):
        end, _ = await run_plan(server_url, with_read({"named_table": {"names": ["db", "main", name]}}))
        assert ("n6k-fusion refuses" in end.get("exception_message", "")) == (name == "nope"), end


async def test_snake_case_files_are_refused(served: Database, server_url: str, secret_file: Path) -> None:
    files = {"items": [{"uri_file": secret_file.as_uri(), "parquet": {}}]}
    assert_refused(*await run_plan(server_url, with_read({"local_files": files})))


@pytest.mark.parametrize("key", ["namedTable", "named_table"])
async def test_read_after_a_python_write_is_refused(served: Database, server_url: str, key: str) -> None:
    async with speaking(server_url) as client:
        link = await client.link(1, None)
        assert await insert(client, link, "") is None
        error = await run(client, link, json.dumps(with_read({key: {"names": ["db", "main", "items"]}})))
    assert error and "does not support transactions" in error


# Numbers


@pytest.mark.parametrize("streams", [0, -1])
async def test_plan_of_no_streams_is_refused(served: Database, server_url: str, streams: int) -> None:
    async with speaking(server_url) as client:
        link = await client.link(1, None)
        await client.control(link, f"PLAN\n1\n{streams}\n0\n{SCAN_PLAN}")
        assert await ending(client, link)


async def test_plan_of_many_streams_is_refused(isolated: Isolated) -> None:
    async with speaking(isolated.url) as client:
        link = await client.link(1, None)
        await client.control(link, f"PLAN\n1\n2000000000\n0\n{SCAN_PLAN}")
        try:
            error = await ending(client, link)
        except (TimeoutError, websockets.ConnectionClosed) as e:
            pytest.fail(isolated.fate() or f"no answer: {e!r}")
    assert error
    await still_serves(isolated.url)


async def test_huge_credit_is_harmless(served: Database, server_url: str) -> None:
    async with speaking(server_url) as client:
        link = await client.link(1, None)
        assert await run(client, link, SCAN_PLAN) is None
        await client.ws.send(pack_frame({"t": 26, "ns": 1, "link": link[1], "stream": 1, "n": (1 << 63) - 1}))
        await client.ws.send(pack_frame({"t": 9, "id": 1}))
        try:
            assert (await recv(client.ws))[0] == {"t": 10, "id": 1}
        except websockets.ConnectionClosed as e:
            pytest.fail(f"the connection broke: {e}")


async def test_advertised_request_limit_holds(database: Database, server_url: str) -> None:
    release = threading.Event()

    def slow() -> pa.Table:
        release.wait(RECV_TIMEOUT_S * 2)
        return SCAN_ITEMS

    database.rpc("main.slow", slow, returns=SCAN_ITEMS.schema)
    try:
        async with websockets.connect(f"ws://{server_url}/ws") as ws:
            await hello(ws)
            await ws.send(pack_frame({"t": 15, "ns": 1, "catalog": "db", "capabilities": []}))
            limit = (await recv(ws))[0]["max_concurrent_reqs"]
            for i in range(1, limit + 2):
                await ws.send(pack_frame({"t": 1, "id": i, "op": 8, "ns": 1, "function": "slow", "args": []}))
            try:
                header, _ = await recv(ws)
            except TimeoutError:
                pytest.fail(f"{limit + 1} requests run at once")
            assert header["t"] == 5 and header["id"] == limit + 1
    finally:
        release.set()


# Memory


@pytest.mark.parametrize("stream", [0, FIRST_SEAM], ids=["control", "rows"])
async def test_frame_that_never_ends_is_refused(isolated: Isolated, stream: int) -> None:
    piece = bytes(MB // 2)
    async with speaking(isolated.url) as client:
        link = await client.link(1, None)
        header = {"t": 24, "ns": 1, "link": link[1], "stream": stream, "fin": False}
        try:
            for _ in range(256 * MB // len(piece)):
                await client.ws.send(pack_frame(header, piece))
            assert await ending(client, link)
        except websockets.ConnectionClosed:
            assert not isolated.fate()
        except TimeoutError:
            pytest.fail(f"the server holds 256 MB of one frame: {isolated.memory_mb():.0f} MB")
    await still_serves(isolated.url)


class Pieces(io.RawIOBase):
    """An Arrow stream, taken as it is written."""

    def __init__(self) -> None:
        self.written = bytearray()

    def writable(self) -> bool:
        return True

    def write(self, data: Any) -> int:
        self.written += data
        return len(data)

    def take(self) -> bytes:
        taken, self.written = bytes(self.written), bytearray()
        return taken


ROWS_A_FRAME, FRAMES = 400, 320


async def test_long_insert_is_not_held_in_memory(pg_tables: None) -> None:
    """128 MB, sent as a client sends it: each frame whole, and only as credits allow."""
    in_postgres = InPostgres()
    in_postgres.make([], {})
    text = pa.array(["n" * 1024] * ROWS_A_FRAME)
    pieces = Pieces()
    with Isolated("postgres") as server:
        async with speaking(server.url) as client:
            link = await client.link(1, None)
            await client.control(link, f"PLAN\n0\n1\n0\n{write_plan('insert', '')}")
            at: dict[str, Any] = {"ns": 1, "link": link[1], "stream": FIRST_SEAM}
            schema = pa.schema([("c0", pa.int64()), ("c1", pa.string()), ("c2", pa.float64()), ("c3", pa.string())])
            credits, before = 8, server.memory_mb()
            with pa.ipc.new_stream(pa.PythonFile(pieces, "w"), schema) as writer:
                for i in range(FRAMES):
                    ids = pa.array(range(i * ROWS_A_FRAME, (i + 1) * ROWS_A_FRAME), pa.int64())
                    nulls = pa.nulls(ROWS_A_FRAME)
                    writer.write_batch(
                        pa.record_batch([ids, text, nulls.cast(pa.float64()), nulls.cast(pa.string())], schema=schema)
                    )
                    payload = control_frame(f"{i} {i} {i} 0") + pieces.take()
                    await client.ws.send(pack_frame({"t": 24, **at, "fin": True}, payload))
                    credits -= 1
                    while credits == 0:
                        header, _ = await recv(client.ws)
                        assert header["t"] == 26, header
                        credits += header["n"]
            await client.ws.send(pack_frame({"t": 25, **at}))
            async with asyncio.timeout(120):
                while True:
                    try:
                        assert (await client.reply(link))[1] is None
                        break
                    except TimeoutError:
                        assert not server.fate()
            assert await client.end(link, "COMMIT") is None
            grew = server.peak_mb - before
    assert len(in_postgres.stored()) == ROWS_A_FRAME * FRAMES
    assert grew < 64, f"128 MB of rows took {grew:.0f} MB"


# Junk

JUNK: dict[str, bytes | str] = {
    "empty": b"",
    "not msgpack": b"\xc1",
    "cut short": pack_frame({"t": 1, "id": 1, "op": 1, "ns": 1})[:-3],
    "not a map": b"\x01",
    "no type": b"\x80",
    "type is text": b"\x81\xa1t\xa1x",
    "nested": b"\x91" * 1_000_000,
    "array of 4 billion": b"\xdd\xff\xff\xff\xff",
    "map of 4 billion": b"\xdf\xff\xff\xff\xff",
    "string of 4 GB": b"\x81\xa1t\xdb\xff\xff\xff\xff",
    "a text message": "hello",
    "unknown frame type": pack_frame({"t": 1, "id": 1, "op": 1, "ns": 1}).replace(b"\xa1t\x01", b"\xa1t\x63"),
}


@pytest.mark.parametrize("greeted", [False, True], ids=["first", "after hello"])
@pytest.mark.parametrize("junk", JUNK)
async def test_junk_frame_leaves_others_served(served: Database, server_url: str, junk: str, greeted: bool) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as other:
        await hello(other)
        async with websockets.connect(f"ws://{server_url}/ws") as ws:
            if greeted:
                await hello(ws)
            await ws.send(JUNK[junk])
            with pytest.raises(websockets.ConnectionClosed):
                while True:
                    await recv(ws)
        await other.send(pack_frame({"t": 9, "id": 1}))
        assert (await recv(other))[0] == {"t": 10, "id": 1}
    await still_serves(server_url)


def depth(node: object) -> int:
    children = node.values() if isinstance(node, dict) else node if isinstance(node, list) else ()
    return 1 + max(map(depth, children), default=0)


async def test_deepest_plan_json_allows(isolated: Isolated) -> None:
    relation = plans.items("db")
    while depth(plans.query(deeper := plans.where(relation, plans.literal("boolean", True)), 4)) <= 127:
        relation = deeper
    async with speaking(isolated.url) as client:
        link = await client.link(1, None)
        await client.control(link, f"PLAN\n1\n1\n0\n{json.dumps(plans.query(relation, 4))}")
        try:
            await ending(client, link)
        except (TimeoutError, websockets.ConnectionClosed) as e:
            pytest.fail(isolated.fate() or f"no answer: {e!r}")
    await still_serves(isolated.url)


async def test_bottomless_plan_is_an_error(isolated: Isolated) -> None:
    end, _ = await run_plan(isolated.url, '{"relations":' + "[" * 1_000_000)
    assert end.get("exception_message")
    await still_serves(isolated.url)


def arrow() -> bytes:
    pieces = Pieces()
    with pa.ipc.new_stream(pa.PythonFile(pieces, "w"), SCAN_ITEMS.schema) as writer:
        writer.write_table(SCAN_ITEMS)
    return pieces.take()


def corrupted() -> Iterator[tuple[str, bytes]]:
    whole = arrow()
    yield "not arrow", b"\xff" * 64
    for end in range(1, len(whole), 16):
        yield f"cut at {end}", whole[:end]
    rng = random.Random(0)
    for i in range(300):
        broken = bytearray(whole)
        for _ in range(rng.randint(1, 4)):
            broken[rng.randrange(len(broken))] = rng.randrange(256)
        yield f"changed, {i}", bytes(broken)


async def test_corrupt_arrow_always_gets_an_answer(isolated: Isolated) -> None:
    unanswered = []
    async with speaking(isolated.url) as client:
        for what, rows in corrupted():
            link = await client.link(1, None)
            await client.control(link, f"PLAN\n1\n1\n0\n{write_plan('insert', '')}")
            at: dict[str, Any] = {"ns": 1, "link": link[1], "stream": FIRST_SEAM}
            await client.ws.send(pack_frame({"t": 24, **at, "fin": True}, control_frame("0 0 0 0") + rows))
            await client.ws.send(pack_frame({"t": 25, **at}))
            try:
                async with asyncio.timeout(1):
                    await ending(client, link)
            except TimeoutError:
                unanswered.append(what)
            except websockets.ConnectionClosed as e:
                pytest.fail(f"{what}: {isolated.fate() or e!r}")
    assert not unanswered
    await still_serves(isolated.url)
