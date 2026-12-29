"""RPCs that give their rows a step at a time, or are async."""

import asyncio
import contextvars
import threading
from collections.abc import AsyncIterator, Callable, Iterator
from queue import SimpleQueue
from typing import Any

import duckdb
import pyarrow as pa
import pytest
import websockets
from helpers import HANGS_S, Told, Web, connect, hello, recv, run_within
from helpers import client as plain_client
from n6k_fusion import Event, N6kRemote, PythonDatabase, Server, context
from n6k_protocol import pack_frame

N = pa.schema([pa.field("n", pa.int64())])
REQ, SCHEMA, CHUNK, END, ERR, CANCEL, CREDIT = 1, 2, 3, 4, 5, 6, 7


def of(*values: int) -> pa.Table:
    return pa.table({"n": pa.array(values, pa.int64())}, schema=N)


def attached(host: str, tenant: int) -> duckdb.DuckDBPyConnection:
    """With the ``database`` fixture as ``c``."""
    client = plain_client()
    client.execute(f"ATTACH 'n6k://{host}/ann/{tenant}' AS c (TYPE n6k, catalog 'db')")
    return client


class Call:
    """A call on a socket of its own, frame by frame."""

    def __init__(self, ws: Any) -> None:
        self.ws = ws

    async def start(self, function: str, id: int = 1) -> None:
        await self.ws.send(pack_frame({"t": REQ, "ns": 1, "id": id, "op": 8, "function": function}))

    async def take(self) -> int | list[int] | str:
        """The rows of the next chunk, its type if it has none, or what an error says."""
        header, body = await recv(self.ws)
        if header["t"] == ERR:
            return str(header["exception_message"])
        if header["t"] == CHUNK and len(body) > 8:
            return [value for value in self.read(body)]
        return int(header["t"])

    def read(self, body: bytes) -> list[int]:
        with pa.ipc.open_stream(N.serialize().to_pybytes() + body) as reader:
            return reader.read_next_batch()["n"].to_pylist()  # type: ignore[no-any-return]

    async def credit(self) -> None:
        await self.ws.send(pack_frame({"t": CREDIT, "ns": 1, "id": 1, "n": 1}))

    async def cancel(self) -> None:
        await self.ws.send(pack_frame({"t": CANCEL, "ns": 1, "id": 1}))


async def opened(host: str) -> Any:
    ws = await websockets.connect(f"ws://{host}/ann/1/ws")
    await hello(ws)
    await ws.send(pack_frame({"t": 15, "ns": 1, "catalog": "db", "capabilities": []}))
    assert (await recv(ws))[0]["t"] == 16
    return ws


class Endless:
    """Gives 0, 1, … as `go` lets it, sync and async, and notes its end."""

    def __init__(self) -> None:
        self.go = threading.Semaphore(0)
        self.given = 0
        self.gave: SimpleQueue[int] = SimpleQueue()
        self.wake: Callable[[], object] = bool
        self.begun, self.ended = threading.Event(), threading.Event()

    def let(self, n: int = 1) -> None:
        self.go.release(n)
        self.wake()

    def give(self) -> pa.Table:
        self.given += 1
        self.gave.put(self.given)
        return of(self.given - 1)

    def sync(self) -> Iterator[pa.Table]:
        self.begun.set()
        try:
            while True:
                while not self.go.acquire(timeout=0.02):
                    yield of()
                yield self.give()
        finally:
            assert context()["sub"] == "ann"
            self.ended.set()

    async def later(self) -> AsyncIterator[pa.Table]:
        loop, may = asyncio.get_running_loop(), asyncio.Event()
        self.wake = lambda: loop.call_soon_threadsafe(may.set)
        self.begun.set()
        try:
            while True:
                while not self.go.acquire(blocking=False):
                    await may.wait()
                    may.clear()
                yield self.give()
        finally:
            assert context()["sub"] == "ann"
            await asyncio.sleep(0)
            self.ended.set()


@pytest.fixture(params=["sync", "later"])
def endless(request: pytest.FixtureRequest, database: PythonDatabase) -> Endless:
    made = Endless()
    database.rpc("main.f", getattr(made, request.param), returns=N)
    return made


async def test_rows_come_as_they_are_given(endless: Endless, host: str) -> None:
    call = Call(await opened(host))
    await call.start("f")
    assert await call.take() == SCHEMA
    for n in range(3):
        endless.let()
        assert await call.take() == [n]
    assert not endless.ended.is_set()
    await call.ws.close()


@pytest.mark.parametrize("how", ["cancel", "disconnect"])
@pytest.mark.parametrize("started", [False, True], ids=["before a row", "after a row"])
async def test_it_is_stopped(endless: Endless, host: str, how: str, started: bool) -> None:
    call = Call(await opened(host))
    await call.start("f")
    assert await call.take() == SCHEMA
    if started:
        endless.let()
        assert await call.take() == [0]
    else:
        assert await asyncio.to_thread(endless.begun.wait, HANGS_S)
    if how == "cancel":
        await call.cancel()
        assert await call.take() == END
    else:
        await call.ws.close()
    assert await asyncio.to_thread(endless.ended.wait, HANGS_S)
    await call.ws.close()


async def test_slow_client_holds_it_back(endless: Endless, host: str) -> None:
    endless.let(1000)
    call = Call(await opened(host))
    await call.start("f")
    assert await call.take() == SCHEMA
    while await asyncio.to_thread(endless.gave.get, timeout=HANGS_S) < 9:
        pass
    for n in range(8):
        assert await call.take() == [n]
    # Eight are sent on credit, and one waits for it.
    assert endless.given == 9
    await call.credit()
    assert await call.take() == [8]
    await call.ws.close()


def test_limit_stops_it(endless: Endless, host: str) -> None:
    endless.let(5000)
    client = attached(host, 1)
    assert run_within(client, "SELECT * FROM c.f() LIMIT 3") == [(0,), (1,), (2,)]
    assert endless.ended.wait(HANGS_S)


async def one(n: int) -> pa.Table:
    await asyncio.sleep(0)
    return of(n, int(str(context()["tenant"])))


def several(n: int) -> Iterator[pa.Table | pa.RecordBatch]:
    for i in range(n):
        yield of(i) if i % 2 else of(i).to_batches()[0]


async def several_later(n: int) -> AsyncIterator[pa.Table]:
    for i in range(n):
        await asyncio.sleep(0)
        yield pa.table({"other": ["x"], "n": pa.array([i], pa.int32())})


@pytest.fixture
def client(database: PythonDatabase, host: str) -> duckdb.DuckDBPyConnection:
    for fn in (one, several, several_later, fails_first, fails_midway, changes_midway, is_not_rows):
        database.rpc(f"main.{fn.__name__}", fn, returns=N)
    return attached(host, 7)


def fails_first() -> Iterator[pa.Table]:
    raise RuntimeError("no luck")
    yield


async def fails_midway() -> AsyncIterator[pa.Table]:
    yield of(1)
    raise RuntimeError("no more luck")


closed = threading.Event()


def changes_midway() -> Iterator[pa.Table]:
    try:
        yield of(1)
        yield pa.table({"m": [1]})
        yield of(2)
    finally:
        closed.set()


def is_not_rows() -> Iterator[object]:
    yield [1]


def test_each_kind(client: duckdb.DuckDBPyConnection) -> None:
    assert run_within(client, "SELECT * FROM c.one(5)") == [(5,), (7,)]
    assert run_within(client, "SELECT * FROM c.several(3)") == [(0,), (1,), (2,)]
    assert run_within(client, "SELECT * FROM c.several_later(3)") == [(0,), (1,), (2,)]
    for empty in ("several", "several_later"):
        assert run_within(client, f"SELECT * FROM c.{empty}(0)") == []


@pytest.mark.parametrize(
    "name, why",
    [
        ("fails_first", "RuntimeError: no luck"),
        ("fails_midway", "RuntimeError: no more luck"),
        ("changes_midway", "main.changes_midway returned m, not n"),
        ("is_not_rows", "returned list, not a dict of columns"),
    ],
)
def test_failure(client: duckdb.DuckDBPyConnection, name: str, why: str) -> None:
    closed.clear()
    with pytest.raises(duckdb.Error, match=why):
        run_within(client, f"SELECT * FROM c.{name}()")
    assert run_within(client, "SELECT count(*) FROM c.several(2)") == [(2,)]
    if name == "changes_midway":
        assert closed.wait(HANGS_S)


async def test_rows_before_a_failure_are_sent(client: duckdb.DuckDBPyConnection, host: str) -> None:
    call = Call(await opened(host))
    await call.start("fails_midway")
    assert [await call.take(), await call.take()] == [SCHEMA, [1]]
    assert "no more luck" in str(await call.take())
    await call.ws.close()


held: contextvars.ContextVar[str] = contextvars.ContextVar("held")


@pytest.mark.parametrize("kind", ["sync", "async"])
async def test_contextvar_is_held_across_steps(database: PythonDatabase, host: str, kind: str) -> None:
    def sync() -> Iterator[pa.Table]:
        token = held.set("mine")
        for _ in range(20):
            yield of(len(held.get()))
        held.reset(token)

    async def later() -> AsyncIterator[pa.Table]:
        for rows in sync():
            yield rows

    database.rpc("main.f", sync if kind == "sync" else later, returns=N)
    client = attached(host, 1)
    assert await asyncio.to_thread(run_within, client, "SELECT sum(n) FROM c.f()") == [(80,)]


async def test_timeout_is_held_across_steps(database: PythonDatabase, host: str) -> None:
    waits, caught = threading.Event(), threading.Event()
    end: list[Callable[[], object]] = []

    async def f() -> AsyncIterator[pa.Table]:
        loop = asyncio.get_running_loop()
        try:
            async with asyncio.timeout(None) as timer:
                end.append(lambda: loop.call_soon_threadsafe(timer.reschedule, loop.time()))
                for n in range(1000):
                    if n == 8:
                        waits.set()
                    yield of(n)
        except TimeoutError:
            caught.set()
            yield of(-1)

    database.rpc("main.f", f, returns=N)
    call = Call(await opened(host))
    await call.start("f")
    assert await call.take() == SCHEMA
    # It ends while the function waits for a client that takes nothing.
    assert await asyncio.to_thread(waits.wait, HANGS_S)
    end[0]()
    assert await asyncio.to_thread(caught.wait, HANGS_S)
    assert [await call.take() for _ in range(8)] == [[n] for n in range(8)]
    await call.credit()
    await call.credit()
    assert [await call.take(), await call.take()] == [[8], [-1]]
    await call.ws.close()


def test_more_in_all_than_the_client_may_hold(web: Web) -> None:
    wide = pa.schema([pa.field("s", pa.string())])

    def f() -> Iterator[pa.Table]:
        for _ in range(64):
            yield pa.table({"s": ["x" * 1024] * 1024}, schema=wide)

    functions, small = PythonDatabase(), Server(client_memory_limit=8 << 20)
    functions.rpc("main.f", f, returns=wide)
    small.add("d", functions)
    n = next(web.numbers)
    web.servers[n] = small
    client = connect(f"127.0.0.1:{web.port}/{n}", "ann/1")
    assert run_within(client, "SELECT count(*) FROM d.f()") == [(64 * 1024,)]


async def test_event_at_its_end(web: Web, endless: Endless, database: PythonDatabase) -> None:
    told = Told[Event]()
    server = Server(on_event=told)
    server.add("db", database)
    n = next(web.numbers)
    web.servers[n] = server
    endless.let(2)
    call = Call(await opened(f"127.0.0.1:{web.port}/{n}"))
    await call.start("f")
    assert [await call.take() for _ in range(3)] == [SCHEMA, [0], [1]]
    await call.cancel()
    assert await call.take() == END
    event = await asyncio.to_thread(told.next)
    assert (event.verb, event.outcome, event.rows) == ("call", "cancelled", 2)
    await call.ws.close()


async def test_many_quiet_streams_hold_up_no_one(database: PythonDatabase, host: str) -> None:
    """More than there are threads for what blocks."""
    started = threading.Semaphore(0)

    async def quiet() -> AsyncIterator[pa.Table]:
        started.release()
        await asyncio.Event().wait()
        yield of(1)

    database.rpc("main.quiet", quiet, returns=N)
    database.table("main.t", lambda: of(1))
    sockets = [await opened(host) for _ in range(10)]
    for ws in sockets:
        for id in range(1, 61):
            await Call(ws).start("quiet", id)
    assert await asyncio.to_thread(lambda: all(started.acquire(timeout=HANGS_S) for _ in range(600)))
    client = attached(host, 1)
    assert await asyncio.to_thread(run_within, client, "SELECT n FROM c.main.t") == [(1,)]
    for ws in sockets:
        # A close would wait for what is unread.
        ws.transport.abort()


async def test_through_another_server(web: Web, endless: Endless, database: PythonDatabase) -> None:
    def address_of(number: int) -> str:
        return f"127.0.0.1:{web.port}/{number}"

    remote, near = Server(), Server()
    remote.add("src", database)
    numbers = next(web.numbers), next(web.numbers)
    web.servers[numbers[0]] = remote
    url = f"n6k://{address_of(numbers[0])}/ann/1"
    near.add("db", N6kRemote(url).provider("src", grants={"*": {"call": True}}))
    web.servers[numbers[1]] = near
    await near.wait_until_open()
    call = Call(await opened(address_of(numbers[1])))
    await call.start("f")
    assert await call.take() == SCHEMA
    endless.let(1000)
    assert [await call.take() for _ in range(8)] == [[n] for n in range(8)]
    await call.cancel()
    assert await call.take() == END
    assert await asyncio.to_thread(endless.ended.wait, HANGS_S)
    await call.ws.close()
