"""``Server(on_change=...)``: what the host is told of the databases it serves."""

import asyncio
import threading
from collections.abc import Iterator

import pytest
from helpers import Slow, items
from n6k_fusion import Change, Server


class Told:
    def __init__(self) -> None:
        self.changes: list[Change] = []
        self.loops: list[asyncio.AbstractEventLoop] = []

    def __call__(self, change: Change) -> None:
        self.changes.append(change)
        self.loops.append(asyncio.get_running_loop())

    def kinds(self) -> list[tuple[str, str]]:
        return [(change.kind, change.name) for change in self.changes]

    async def until(self, count: int) -> list[Change]:
        async with asyncio.timeout(5):
            while len(self.changes) < count:
                await asyncio.sleep(0.01)
        # Any more there should not be.
        await asyncio.sleep(0.05)
        assert len(self.changes) == count, self.kinds()
        return self.changes


@pytest.fixture
def told() -> Told:
    return Told()


@pytest.fixture
def slow() -> Iterator[Slow]:
    slow = Slow()
    yield slow
    slow.go.set()


def failing(why: str = "no luck") -> Slow:
    fails = Slow(fails=why)
    fails.go.set()
    return fails


async def until(event: threading.Event) -> None:
    assert await asyncio.to_thread(event.wait, 5)


async def test_each_kind(told: Told) -> None:
    server = Server(on_change=told)
    first, second, fails, never = items(), items(), failing(), failing("nor here")
    server.add("d", first)
    await told.until(1)
    await server.replace("d", second)
    with pytest.raises(ValueError, match="no luck"):
        await server.replace("d", fails)
    await told.until(3)
    server.remove("d")
    server.add("e", never)
    changes = await told.until(5)
    assert [(c.kind, c.name, c.provider, c.error) for c in changes] == [
        ("opened", "d", first, None),
        ("replaced", "d", second, None),
        ("replace_failed", "d", fails, "d: RuntimeError: no luck"),
        ("removed", "d", second, None),
        ("open_failed", "e", never, "e: RuntimeError: nor here"),
    ]
    assert [c.duration is None for c in changes] == [False, False, False, True, False]
    assert all(c.duration is None or 0 <= c.duration < 5 for c in changes)
    assert set(told.loops) == {asyncio.get_running_loop()}


async def test_duration_is_since_it_was_added(told: Told, slow: Slow) -> None:
    server = Server(on_change=told)
    server.add("d", slow)
    await asyncio.sleep(0.2)
    slow.go.set()
    [change] = await told.until(1)
    assert change.duration is not None and change.duration >= 0.2


async def test_each_is_told_as_it_opens(told: Told, slow: Slow) -> None:
    server = Server(on_change=told)
    server.add("slow", slow)
    server.add("d", items())
    await told.until(1)
    slow.go.set()
    await told.until(2)
    assert told.kinds() == [("opened", "d"), ("opened", "slow")]


async def test_one_that_cannot_replace_what_opens_or_failed(told: Told, slow: Slow) -> None:
    server = Server(on_change=told)
    server.add("d", slow)
    with pytest.raises(ValueError):
        await server.replace("d", failing())
    await told.until(1)
    slow.fails = "nor this"
    slow.go.set()
    await told.until(2)
    with pytest.raises(ValueError):
        await server.replace("d", failing())
    await told.until(3)
    await server.replace("d", items())
    await told.until(4)
    assert [kind for kind, _ in told.kinds()] == ["replace_failed", "open_failed", "replace_failed", "replaced"]


@pytest.mark.parametrize("fails", [None, "no luck"])
async def test_removed_before_it_is_open(told: Told, slow: Slow, fails: str | None) -> None:
    server = Server(on_change=told)
    slow.fails = fails
    server.add("d", slow)
    await until(slow.started)
    server.remove("d")
    slow.go.set()
    [removed] = await told.until(1)
    assert (removed.kind, removed.provider) == ("removed", slow)


async def test_removed_while_it_is_replaced(told: Told, slow: Slow) -> None:
    server = Server(on_change=told)
    before = items()
    server.add("d", before)
    await told.until(1)
    replacing = asyncio.create_task(server.replace("d", slow))
    await until(slow.started)
    server.remove("d")
    slow.go.set()
    with pytest.raises(ValueError, match="removed"):
        await replacing
    assert (await told.until(2))[1].provider is before
    assert told.kinds() == [("opened", "d"), ("removed", "d")]


@pytest.mark.parametrize("fails", [None, "no luck"])
async def test_superseded_is_not_told(told: Told, slow: Slow, fails: str | None) -> None:
    server = Server(on_change=told)
    slow.fails = fails
    second = Slow(fails=fails)
    server.add("d", slow)
    replacing = asyncio.create_task(server.replace("d", second))
    await until(slow.started)
    await until(second.started)
    await server.replace("d", items())
    slow.go.set()
    second.go.set()
    with pytest.raises(ValueError, match="superseded"):
        await replacing
    await told.until(1)
    assert told.kinds() == [("replaced", "d")]


async def test_given_up_or_refused_at_once_is_not_told(told: Told, slow: Slow) -> None:
    server = Server(on_change=told)
    server.add("d", items())
    await told.until(1)
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(server.replace("d", slow), 0.05)
    slow.go.set()
    with pytest.raises(ValueError, match="include"):
        await server.replace("d", items(), include="$sub = ")
    with pytest.raises(ValueError, match="nope"):
        await server.replace("nope", items())
    await told.until(1)


async def test_server_of_a_server(told: Told) -> None:
    outer_told = Told()
    inner, outer = Server(on_change=told), Server(on_change=outer_told)
    inner.add("a", items())
    provider = inner.provider("a")
    outer.add("d", provider)
    await outer_told.until(1)
    await inner.replace("a", items())
    inner.remove("a")
    await told.until(3)
    assert told.kinds() == [("opened", "a"), ("replaced", "a"), ("removed", "a")]
    assert (await outer_told.until(2))[1].provider is provider
    assert outer_told.kinds() == [("opened", "d"), ("removed", "d")]
    outer.add("d", items())
    await outer_told.until(3)


def test_added_before_there_is_a_loop(told: Told) -> None:
    server = Server(on_change=told)
    server.add("d", items())
    server._databases["d"].opening.result(5)
    assert not told.changes

    async def serve(count: int) -> None:
        await server.wait_until_open()
        await told.until(count)

    asyncio.run(serve(1))
    # That loop is closed.
    server.add("e", items())
    server._databases["e"].opening.result(5)
    asyncio.run(serve(2))
    assert told.kinds() == [("opened", "d"), ("opened", "e")]


async def test_async_and_in_order_though_one_raises(caplog: pytest.LogCaptureFixture) -> None:
    log: list[str] = []
    go = asyncio.Event()

    async def on_change(change: Change) -> None:
        log.append(f"{change.kind} starts")
        await go.wait()
        log.append(f"{change.kind} ends")
        if change.kind == "opened":
            raise RuntimeError("no luck")

    server = Server(on_change=on_change)
    server.add("d", items())
    await server.wait_until_open()
    await server.replace("d", items())
    server.remove("d")
    await asyncio.sleep(0.05)
    assert log == ["opened starts"]
    go.set()
    async with asyncio.timeout(5):
        while len(log) < 6:
            await asyncio.sleep(0.01)
    assert log == [f"{kind} {what}" for kind in ("opened", "replaced", "removed") for what in ("starts", "ends")]
    assert caplog.text.count("on_change raised") == 1
