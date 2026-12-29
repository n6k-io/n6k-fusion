"""What becomes of the databases a server opens, replaces and removes, and what ``Server(on_change=...)`` tells of it."""

import asyncio
import logging

import pytest
from helpers import EVERYTHING, HANGS_S, Slow, Told, wait_until_open, warned
from n6k_fusion import Change, PythonDatabase, Server


@pytest.fixture
def told() -> Told[Change]:
    return Told()


@pytest.fixture
def server(told: Told[Change]) -> Server:
    return Server(on_change=told)


def items(id: int) -> PythonDatabase:
    database = PythonDatabase()
    database.table("items", lambda: {"id": [id]})
    return database


def misfit() -> PythonDatabase:
    """Cannot be served."""
    database = items(0)
    database.set_grants({"main.nope": {"select": True}})
    return database


async def ids(server: Server, name: str = "d") -> list[int]:
    async with server.session() as session:
        return [row["id"] for row in (await session.query(f"SELECT id FROM {name}.main.items")).to_pylist()]


async def so_far(server: Server, told: Told[Change]) -> list[tuple[str, str]]:
    """Changes are told in order: once one made now is, so are all before it."""
    server.add("last", items(0))
    changes = await asyncio.to_thread(told.until, name="last")
    server.remove("last")
    await asyncio.to_thread(told.until, name="last")
    return [(change.kind, change.name) for change in changes[:-1]]


async def begun(slow: Slow) -> None:
    assert await asyncio.to_thread(slow.started.wait, HANGS_S)


async def let_go(slow: Slow) -> None:
    """And waits until the thread that opens it is done with it."""
    slow.go.set()
    await asyncio.to_thread(slow.set_grants, EVERYTHING)


# What is told


async def test_each_kind(server: Server, told: Told[Change]) -> None:
    first, second, cannot, never = items(1), items(2), misfit(), misfit()
    server.add("d", first)
    await server.wait_until_open()
    await server.replace("d", second)
    with pytest.raises(ValueError, match="nope") as failed:
        await server.replace("d", cannot)
    server.remove("d")
    server.add("e", never)
    changes = [await asyncio.to_thread(told.next) for _ in range(5)]
    assert [(c.kind, c.name, c.provider) for c in changes] == [
        ("opened", "d", first),
        ("replaced", "d", second),
        ("replace_failed", "d", cannot),
        ("removed", "d", second),
        ("open_failed", "e", never),
    ]
    errors = [c.error for c in changes]
    assert errors[:2] == [None, None] and errors[2] == str(failed.value) and errors[3] is None
    assert errors[4] is not None and errors[4].startswith("e: main.nope")
    assert [c.duration is None for c in changes] == [False, False, False, True, False]


async def test_server_of_a_server(server: Server, told: Told[Change]) -> None:
    inner_told = Told[Change]()
    inner = Server(on_change=inner_told)
    inner.add("a", items(1))
    provider = inner.provider("a")
    server.add("d", provider)
    await server.wait_until_open()
    await inner.replace("a", items(2))
    assert await ids(server) == [2]
    inner.remove("a")
    server.add("d", items(3))
    await server.wait_until_open()
    assert await so_far(inner, inner_told) == [("opened", "a"), ("replaced", "a"), ("removed", "a")]
    changes = [await asyncio.to_thread(told.next) for _ in range(3)]
    assert [(c.kind, c.name) for c in changes] == [("opened", "d"), ("removed", "d"), ("opened", "d")]
    assert changes[1].provider is provider


@pytest.mark.parametrize("fails", [None, "no luck"], ids=["opens", "fails"])
async def test_nothing_after_it_is_removed(server: Server, told: Told[Change], fails: str | None) -> None:
    added, given = Slow(fails=fails), Slow(fails=fails)
    server.add("d", added)
    replacing = asyncio.create_task(server.replace("d", given))
    await begun(added)
    await begun(given)
    server.remove("d")
    await let_go(added)
    await let_go(given)
    with pytest.raises(ValueError):
        await replacing
    assert await so_far(server, told) == [("removed", "d")]


async def test_nothing_of_a_replacement_given_up_or_refused(server: Server, told: Told[Change]) -> None:
    server.add("d", items(1))
    await server.wait_until_open()
    for slow in (Slow(), Slow(fails="no luck")):
        replacing = asyncio.create_task(server.replace("d", slow))
        await begun(slow)
        replacing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await replacing
        await let_go(slow)
    with pytest.raises(ValueError, match="include"):
        await server.replace("d", items(2), include="$sub = ")
    with pytest.raises(ValueError, match="nope"):
        await server.replace("nope", items(2))
    assert await so_far(server, told) == [("opened", "d")]
    assert await ids(server) == [1]


# On which loop, and how


def test_held_until_there_is_a_loop(server: Server, told: Told[Change]) -> None:
    server.add("d", items(1))
    assert asyncio.run(so_far(server, told)) == [("opened", "d")]
    # That loop is closed.
    server.add("e", items(1))
    wait_until_open(server)
    assert asyncio.run(so_far(server, told)) == [("opened", "e")]


async def test_on_the_loop_of_the_host_from_another_thread() -> None:
    told: asyncio.Queue[asyncio.AbstractEventLoop] = asyncio.Queue()
    server = Server(on_change=lambda _: told.put_nowait(asyncio.get_running_loop()))
    await asyncio.to_thread(server.add, "d", items(1))
    assert await asyncio.wait_for(told.get(), HANGS_S) is asyncio.get_running_loop()


async def test_async_and_in_order_though_one_raises(caplog: pytest.LogCaptureFixture) -> None:
    log: list[str] = []
    done = asyncio.Event()

    async def on_change(change: Change) -> None:
        log.append(f"{change.name} starts")
        await asyncio.sleep(0)
        log.append(f"{change.name} ends")
        if change.name == "a":
            raise RuntimeError("no luck")
        if change.name == "c":
            done.set()

    server = Server(on_change=on_change)
    with caplog.at_level(logging.ERROR):
        for name in "abc":
            server.add(name, items(1))
            await server.wait_until_open()
        await asyncio.wait_for(done.wait(), HANGS_S)
    assert log == [f"{name} {what}" for name in "abc" for what in ("starts", "ends")]
    assert caplog.text.count("on_change raised") == 1


# Superseding


@pytest.mark.parametrize("fails", [None, "no luck"], ids=["opens", "fails"])
async def test_replaced_before_it_is_open(
    server: Server, told: Told[Change], caplog: pytest.LogCaptureFixture, fails: str | None
) -> None:
    added = Slow(fails=fails)
    server.add("d", added)
    await begun(added)
    await server.replace("d", items(2))
    await server.wait_until_open()
    await let_go(added)
    assert await ids(server) == [2]
    assert await so_far(server, told) == [("replaced", "d")]
    assert warned(caplog) == []


async def test_what_opens_goes_on_if_its_replacement_fails(server: Server, told: Told[Change]) -> None:
    added = Slow()
    server.add("d", added)
    with pytest.raises(ValueError, match="nope"):
        await server.replace("d", misfit())
    added.go.set()
    await server.wait_until_open()
    assert await ids(server) == [1]
    assert await so_far(server, told) == [("replace_failed", "d"), ("opened", "d")]


async def test_one_that_failed_is_replaced(server: Server, told: Told[Change]) -> None:
    server.add("d", misfit())
    with pytest.raises(ValueError, match="nope"):
        await server.wait_until_open()
    await server.replace("d", items(1))
    await server.wait_until_open()
    assert await ids(server) == [1]
    assert await so_far(server, told) == [("open_failed", "d"), ("replaced", "d")]


@pytest.mark.parametrize("fails", [None, "no luck"], ids=["opens", "fails"])
async def test_later_replacement_wins(server: Server, told: Told[Change], fails: str | None) -> None:
    server.add("d", items(1))
    await server.wait_until_open()
    slow = Slow(fails=fails)
    earlier = asyncio.create_task(server.replace("d", slow))
    await begun(slow)
    await server.replace("d", items(3))
    slow.go.set()
    with pytest.raises(ValueError, match="d: superseded"):
        await earlier
    assert await ids(server) == [3]
    assert await so_far(server, told) == [("opened", "d"), ("replaced", "d")]


async def test_earlier_replacement_goes_on_if_the_later_fails(server: Server, told: Told[Change]) -> None:
    server.add("d", items(1))
    await server.wait_until_open()
    slow = Slow(id=2)
    earlier = asyncio.create_task(server.replace("d", slow))
    await begun(slow)
    with pytest.raises(ValueError, match="nope"):
        await server.replace("d", misfit())
    slow.go.set()
    await earlier
    assert await ids(server) == [2]
    assert await so_far(server, told) == [("opened", "d"), ("replace_failed", "d"), ("replaced", "d")]


async def test_server_of_a_server_whose_opening_is_replaced(server: Server) -> None:
    inner, slow = Server(), Slow()
    inner.add("a", slow)
    server.add("d", inner.provider("a"))
    await begun(slow)
    await inner.replace("a", items(2))
    await server.wait_until_open()
    await let_go(slow)
    assert await ids(server) == [2]
    await inner.replace("a", items(3))
    assert await ids(server) == [3]
