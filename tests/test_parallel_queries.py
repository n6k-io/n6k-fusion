"""``Limits(parallel_queries=...)``, of sessions."""

import asyncio
import threading
from typing import Any

import pytest
from helpers import EVERYTHING, HANGS_S
from n6k_fusion import Limiter, LimitReached, Limits, PythonDatabase, Server

ONE = Limits(parallel_queries=1)


class Gated:
    """``main.t``, whose function says when it runs, and waits."""

    def __init__(self) -> None:
        self.runs, self.may_end = threading.Event(), threading.Event()
        self.database = PythonDatabase()
        self.database.table("main.t", self.read, returns={"id": int}, cache=False, grants=EVERYTHING["*"])

    def read(self) -> dict[str, list[int]]:
        self.runs.set()
        assert self.may_end.wait(HANGS_S)
        return {"id": [1]}


async def test_sessions_of_every_server_share_places() -> None:
    gated, limiter = Gated(), Limiter(limits=ONE)
    servers = [Server(limiter=limiter, idle_timeout=60) for _ in range(2)]
    for server in servers:
        server.add("d", gated.database)
        await server.wait_until_open()
    async with servers[0].session(autocommit=True) as one, servers[1].session(autocommit=True) as two:
        first = asyncio.ensure_future(one.query("SELECT id FROM d.main.t"))
        assert await asyncio.to_thread(gated.runs.wait, HANGS_S)
        gated.runs.clear()
        second = asyncio.ensure_future(two.query("SELECT id FROM d.main.t"))
        await asyncio.sleep(0.1)
        assert not gated.runs.is_set()
        gated.may_end.set()
        assert [len(rows) for rows in await asyncio.gather(first, second)] == [1, 1]


async def test_transaction_keeps_its_place() -> None:
    gated = Gated()
    gated.may_end.set()
    server = Server(limiter=Limiter(limits=ONE, queue_time=0), idle_timeout=60)
    server.add("d", gated.database)
    await server.wait_until_open()
    async with server.session() as one, server.session() as two:
        for end in (one.commit, one.rollback):
            await one.query("SELECT id FROM d.main.t")
            with pytest.raises(LimitReached, match="all servers together may run 1 at once"):
                await two.query("SELECT id FROM d.main.t")
            await one.query("SELECT id FROM d.main.t")
            await end()
            await two.query("SELECT id FROM d.main.t")
            await two.commit()


@pytest.mark.parametrize("limits", [{"limits": ONE}, {"per_connection": ONE}], ids=str)
def test_idle_timeout_is_needed(limits: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="idle_timeout"):
        Server(limiter=Limiter(**limits))


@pytest.mark.parametrize("seconds", [-1, float("inf"), float("nan")])
def test_queue_time_is_a_time(seconds: float) -> None:
    with pytest.raises(ValueError, match="queue_time"):
        Limiter(queue_time=seconds)
