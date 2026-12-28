"""What becomes of the databases a server opens, replaces and removes, and what ``Server(on_change=...)`` tells of it. What
the server would open on a thread runs when the test says, so each order of events is the only one there can be."""

import asyncio
import logging
import threading
from collections.abc import Callable, Coroutine
from types import SimpleNamespace
from typing import Any

import pytest
from helpers import warned
from n6k_fusion import Change, PythonDatabase, Server


class Threads:
    """In place of ``threading.Thread``: each runs in ``start``, unless ``hold`` is set. Then it runs once ``run``."""

    def __init__(self) -> None:
        self.hold = False
        self.held: list[Callable[[], None]] = []

    def thread(self, target: Callable[..., None], args: tuple[Any, ...], daemon: bool) -> SimpleNamespace:
        return SimpleNamespace(start=lambda: self.start(lambda: target(*args)))

    def start(self, run: Callable[[], None]) -> None:
        if self.hold:
            self.held.append(run)
        else:
            run()

    def add(self, server: Server, name: str, provider: PythonDatabase) -> Callable[[], None]:
        """Adds it, and gives what opens it."""
        self.hold = True
        server.add(name, provider)
        self.hold = False
        return self.held.pop()

    def replace(
        self, server: Server, name: str, provider: PythonDatabase
    ) -> tuple[asyncio.Task[None], Callable[[], None]]:
        self.hold = True
        task = started(server.replace(name, provider))
        self.hold = False
        return task, self.held.pop()


def started(work: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
    """Has run as far as it can."""
    return asyncio.Task(work, loop=asyncio.get_running_loop(), eager_start=True)


class Told:
    def __init__(self) -> None:
        self.changes: list[Change] = []
        self.loops: set[asyncio.AbstractEventLoop] = set()
        self.last: tuple[str, asyncio.Future[None]] | None = None

    def __call__(self, change: Change) -> None:
        self.loops.add(asyncio.get_running_loop())
        if self.last is not None and change.name == self.last[0]:
            self.last[1].set_result(None)
        else:
            self.changes.append(change)

    async def all(self, server: Server, last: str = "last") -> list[tuple[str, str]]:
        """Changes are told in order: once one made now is, so are all before it."""
        self.last = last, asyncio.get_running_loop().create_future()
        server.add(last, items(0))
        await self.last[1]
        return [(change.kind, change.name) for change in self.changes]


@pytest.fixture
def threads(monkeypatch: pytest.MonkeyPatch) -> Threads:
    threads = Threads()
    monkeypatch.setattr("n6k_fusion.server.threading", SimpleNamespace(Thread=threads.thread, Lock=threading.Lock))
    return threads


@pytest.fixture
def told() -> Told:
    return Told()


@pytest.fixture
def server(threads: Threads, told: Told) -> Server:
    return Server(on_change=told)


def items(id: int) -> PythonDatabase:
    database = PythonDatabase()
    database.table("items", lambda: {"id": [id]})
    return database


def misfit() -> PythonDatabase:
    """Cannot be served."""
    database = items(0)
    database._backend.provided.specs = [(("main", "nope"), [("select", None, None)])]
    return database


async def ids(server: Server, name: str = "d") -> list[int]:
    async with server.session() as session:
        return [row["id"] for row in (await session.query(f"SELECT id FROM {name}.main.items")).to_pylist()]


# What is told


async def test_each_kind(server: Server, told: Told) -> None:
    first, second, cannot, never = items(1), items(2), misfit(), misfit()
    server.add("d", first)
    await server.replace("d", second)
    with pytest.raises(ValueError, match="nope") as failed:
        await server.replace("d", cannot)
    server.remove("d")
    server.add("e", never)
    await told.all(server)
    assert [(c.kind, c.name, c.provider) for c in told.changes] == [
        ("opened", "d", first),
        ("replaced", "d", second),
        ("replace_failed", "d", cannot),
        ("removed", "d", second),
        ("open_failed", "e", never),
    ]
    errors = [c.error for c in told.changes]
    assert errors[:2] == [None, None] and errors[2] == str(failed.value) and errors[3] is None
    assert errors[4] is not None and errors[4].startswith("e: main.nope")
    assert [c.duration is None for c in told.changes] == [False, False, False, True, False]


async def test_duration_is_since_the_call(
    server: Server, told: Told, threads: Threads, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = SimpleNamespace(now=10.0)
    monkeypatch.setattr("n6k_fusion.server.time", SimpleNamespace(monotonic=lambda: clock.now))
    open_it = threads.add(server, "d", items(1))
    clock.now = 13.0
    open_it()
    await told.all(server)
    assert told.changes[0].duration == 3.0


async def test_server_of_a_server(server: Server, told: Told) -> None:
    inner_told = Told()
    inner = Server(on_change=inner_told)
    inner.add("a", items(1))
    provider = inner.provider("a")
    server.add("d", provider)
    await inner.replace("a", items(2))
    assert await ids(server) == [2]
    inner.remove("a")
    server.add("d", items(3))
    assert await inner_told.all(inner) == [("opened", "a"), ("replaced", "a"), ("removed", "a")]
    assert await told.all(server) == [("opened", "d"), ("removed", "d"), ("opened", "d")]
    assert told.changes[1].provider is provider


@pytest.mark.parametrize("make", [lambda: items(1), misfit], ids=["opens", "fails"])
async def test_nothing_after_it_is_removed(
    server: Server, told: Told, threads: Threads, make: Callable[[], PythonDatabase]
) -> None:
    open_added = threads.add(server, "d", make())
    replacing, open_replacing = threads.replace(server, "d", make())
    server.remove("d")
    open_added()
    open_replacing()
    with pytest.raises(ValueError):
        await replacing
    assert await told.all(server) == [("removed", "d")]


async def test_nothing_of_a_replacement_given_up_or_refused(server: Server, told: Told, threads: Threads) -> None:
    server.add("d", items(1))
    for provider in (items(2), misfit()):
        replacing, open_it = threads.replace(server, "d", provider)
        replacing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await replacing
        open_it()
    with pytest.raises(ValueError, match="include"):
        await server.replace("d", items(2), include="$sub = ")
    with pytest.raises(ValueError, match="nope"):
        await server.replace("nope", items(2))
    assert await told.all(server) == [("opened", "d")]
    assert await ids(server) == [1]


# On which loop, and how


def test_held_until_there_is_a_loop(server: Server, told: Told) -> None:
    server.add("d", items(1))
    assert told.changes == []
    assert asyncio.run(told.all(server, "one")) == [("opened", "d")]
    # That loop is closed.
    server.add("e", items(1))
    assert asyncio.run(told.all(server, "two")) == [("opened", "d"), ("opened", "e")]


async def test_on_the_loop_of_the_host_from_another_thread(server: Server, told: Told) -> None:
    await asyncio.to_thread(server.add, "d", items(1))
    assert await told.all(server) == [("opened", "d")]
    assert told.loops == {asyncio.get_running_loop()}


def test_async_and_in_order_though_one_raises(threads: Threads, caplog: pytest.LogCaptureFixture) -> None:
    log: list[str] = []

    async def run() -> None:
        loop = asyncio.get_running_loop()
        done = loop.create_future()

        async def on_change(change: Change) -> None:
            log.append(f"{change.name} starts")
            others_run = loop.create_future()
            loop.call_soon(others_run.set_result, None)
            await others_run
            log.append(f"{change.name} ends")
            if change.name == "a":
                raise RuntimeError("no luck")
            if change.name == "c":
                done.set_result(None)

        server = Server(on_change=on_change)
        for name in "abc":
            server.add(name, items(1))
        await done

    with caplog.at_level(logging.ERROR):
        asyncio.run(run())
    assert log == [f"{name} {what}" for name in "abc" for what in ("starts", "ends")]
    assert caplog.text.count("on_change raised") == 1


# Superseding


@pytest.mark.parametrize("make", [lambda: items(1), misfit], ids=["opens", "fails"])
async def test_replaced_before_it_is_open(
    server: Server,
    told: Told,
    threads: Threads,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    make: Callable[[], PythonDatabase],
) -> None:
    added = make()
    open_added = threads.add(server, "d", added)
    opening = server._databases["d"].opening

    def refuse() -> None:
        raise AssertionError("the thread that opens it holds this lock")

    with monkeypatch.context() as while_it_opens:
        while_it_opens.setattr(added._backend, "current_lock", refuse)
        await server.replace("d", items(2))
    assert opening.done()
    await server.wait_until_open()
    open_added()
    assert await ids(server) == [2]
    assert await told.all(server) == [("replaced", "d")]
    assert warned(caplog) == []


async def test_what_opens_goes_on_if_its_replacement_fails(server: Server, told: Told, threads: Threads) -> None:
    open_added = threads.add(server, "d", items(1))
    with pytest.raises(ValueError, match="nope"):
        await server.replace("d", misfit())
    open_added()
    assert await ids(server) == [1]
    assert await told.all(server) == [("replace_failed", "d"), ("opened", "d")]


async def test_one_that_failed_is_replaced(server: Server, told: Told) -> None:
    server.add("d", misfit())
    await server.replace("d", items(1))
    await server.wait_until_open()
    assert await ids(server) == [1]
    assert await told.all(server) == [("open_failed", "d"), ("replaced", "d")]


@pytest.mark.parametrize("make", [lambda: items(2), misfit], ids=["opens", "fails"])
async def test_later_replacement_wins(
    server: Server, told: Told, threads: Threads, make: Callable[[], PythonDatabase]
) -> None:
    server.add("d", items(1))
    earlier, open_earlier = threads.replace(server, "d", make())
    await server.replace("d", items(3))
    open_earlier()
    with pytest.raises(ValueError, match="d: superseded"):
        await earlier
    assert await ids(server) == [3]
    assert await told.all(server) == [("opened", "d"), ("replaced", "d")]


async def test_earlier_replacement_goes_on_if_the_later_fails(server: Server, told: Told, threads: Threads) -> None:
    server.add("d", items(1))
    earlier, open_earlier = threads.replace(server, "d", items(2))
    with pytest.raises(ValueError, match="nope"):
        await server.replace("d", misfit())
    open_earlier()
    await earlier
    assert await ids(server) == [2]
    assert await told.all(server) == [("opened", "d"), ("replace_failed", "d"), ("replaced", "d")]


async def test_server_of_a_server_whose_opening_is_replaced(server: Server, threads: Threads) -> None:
    inner = Server()
    open_inner = threads.add(inner, "a", items(1))
    opening = inner._databases["a"].opening
    open_outer = threads.add(server, "d", inner.provider("a"))  # type: ignore[arg-type]
    await inner.replace("a", items(2))
    assert opening.done()
    open_outer()
    open_inner()
    assert await ids(server) == [2]
    await inner.replace("a", items(3))
    assert await ids(server) == [3]
