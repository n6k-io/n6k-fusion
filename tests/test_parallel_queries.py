"""``Limits(parallel_queries=...)``, of sessions."""

import asyncio
import threading
from pathlib import Path
from typing import Any

import duckdb
import psycopg
import pytest
from helpers import HANGS_S, PG
from n6k_fusion import DuckDB, Limiter, LimitReached, Limits, MySQL, N6kRemote, Postgres, PythonDatabase, Server

ONE = Limits(parallel_queries=1)


class Gated:
    """``main.t``, whose function says when it runs, and waits."""

    def __init__(self) -> None:
        self.runs, self.may_end = threading.Event(), threading.Event()
        self.database = PythonDatabase()
        self.database.table("main.t", self.read, returns={"id": int}, cache=False, grants={"select": True})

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


async def test_databases_that_share_a_limiter_share_places(tmp_path: Path) -> None:
    """Also those another server serves again."""
    limiter = Limiter(limits=ONE, queue_time=0)
    with duckdb.connect(tmp_path / "db") as db:
        db.execute("CREATE TABLE t AS SELECT 1 AS id")
    made = [DuckDB(tmp_path / "db", read_only=True, limiter=limiter) for _ in range(2)]
    databases = [one.provider(grants={"main.t": {"select": True}}) for one in made]
    first, second = Server(idle_timeout=60), Server(idle_timeout=60)
    first.add("a", databases[0])
    first.add("b", databases[1])
    await first.wait_until_open()
    second.add("a", first.provider("a"))
    await second.wait_until_open()
    sql = "SELECT id FROM {}.main.t"
    async with first.session() as one, second.session() as two:
        await one.query(sql.format("b"))
        with pytest.raises(LimitReached, match="its database may run 1 at once"):
            await two.query(sql.format("a"))
        await one.commit()
        await two.query(sql.format("a"))


async def test_limits_stay_after_a_sync(admin: psycopg.Connection) -> None:
    limiter = Limiter(limits=Limits(parallel_queries=1, query_time=60), queue_time=0)
    postgres = Postgres(**PG, sslmode="disable", grants={"public.users": {"select": True}}, limiter=limiter)
    server, again = Server(idle_timeout=60), Server(idle_timeout=60)
    server.add("pg", postgres)
    await server.wait_until_open()
    again.add("pg", server.provider("pg"))
    await again.wait_until_open()
    for column in ("one", "two"):
        admin.execute(f"ALTER TABLE public.users ADD COLUMN {column} int")
        await asyncio.to_thread(postgres.sync)
        async with server.session() as one, again.session() as two:
            await one.query(f"SELECT {column} FROM pg.public.users")
            with pytest.raises(LimitReached, match="its database"):
                await two.query(f"SELECT {column} FROM pg.public.users")


@pytest.mark.parametrize(
    "limiter",
    [
        Limiter(limits=Limits(memory=1)),
        Limiter(per_connection=ONE),
        Limiter(per_connection=Limits(query_cores=1)),
    ],
    ids=["memory", "per_connection", "query_cores"],
)
def test_a_provider_takes_only_limits_of_databases(limiter: Limiter) -> None:
    for make in (
        lambda: DuckDB(limiter=limiter),
        lambda: MySQL("mysql://h", grants={}, limiter=limiter),
        lambda: N6kRemote("n6k://h", limiter=limiter),
        lambda: Postgres(host="h", database="d", grants={}, limiter=limiter),
    ):
        with pytest.raises(ValueError, match="a provider's limiter"):
            make()


async def test_idle_timeout_is_needed_for_a_database(tmp_path: Path) -> None:
    (tmp_path / "make.sql").write_text("CREATE TABLE t AS SELECT 1 AS id")
    limited = DuckDB(sql=tmp_path / "make.sql", limiter=Limiter(limits=ONE)).provider(grants={"*": {"select": True}})
    with pytest.raises(ValueError, match="idle_timeout"):
        Server().add("d", limited)
    first = Server(idle_timeout=60)
    first.add("d", limited)
    await first.wait_until_open()
    with pytest.raises(ValueError, match="idle_timeout"):
        Server().add("d", first.provider("d"))
    Server().add("d", DuckDB(limiter=Limiter(limits=Limits(query_time=1))).provider(grants={}))
