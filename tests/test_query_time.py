"""``Limits(query_time=...)`` on real databases."""

import asyncio
from collections.abc import Callable
from pathlib import Path

import duckdb
import psycopg
import pytest
from helpers import HANGS_S, MYSQL_DATABASE, MYSQL_URL, PG, run_mysql
from n6k_fusion import DuckDB, Limiter, LimitReached, Limits, MySQL, Postgres, Provider, Server

SELECT = {"select": True}


async def assert_is_stopped(provider: Provider, sql: str, count_running: Callable[[], int] | None = None) -> None:
    """``count_running``: how many statements the database runs for this."""
    async with Server(limiter=Limiter(per_connection=Limits(query_time=0.5))) as server:
        server.add("d", provider)
        await server.wait_until_open()
        for autocommit in (True, False):
            async with server.session(autocommit=autocommit) as session:
                query = asyncio.ensure_future(session.query(sql))
                async with asyncio.timeout(HANGS_S):
                    while count_running is not None and count_running() == 0:
                        await asyncio.sleep(0.01)
                with pytest.raises(LimitReached, match="longer than the 500ms"):
                    await query
                async with asyncio.timeout(HANGS_S):
                    while count_running is not None and count_running() > 0:
                        await asyncio.sleep(0.01)


async def test_postgres_is_stopped(admin: psycopg.Connection) -> None:
    def count_running() -> int:
        running = "datname = current_database() AND state = 'active' AND pid <> pg_backend_pid()"
        row = admin.execute(f"SELECT count(*) FROM pg_stat_activity WHERE {running}").fetchone()
        return 0 if row is None else int(row[0])

    admin.execute("CREATE OR REPLACE VIEW public.slow AS SELECT 1::bigint AS id FROM pg_sleep(300)")
    try:
        provider = Postgres(**PG, sslmode="disable", grants={"public.slow": SELECT})
        await assert_is_stopped(provider, "SELECT * FROM d.public.slow", count_running)
    finally:
        admin.execute("DROP VIEW public.slow")


async def test_mysql_is_stopped(reset_mysql: None) -> None:
    run_mysql(
        f"CREATE OR REPLACE VIEW {MYSQL_DATABASE}.slow AS SELECT id FROM {MYSQL_DATABASE}.orders WHERE SLEEP(300) = 0"
    )
    slow = f"{MYSQL_DATABASE}.slow"
    await assert_is_stopped(MySQL(MYSQL_URL, tables=[slow], grants={slow: SELECT}), f"SELECT * FROM d.{slow}")


async def test_duckdb_is_stopped(tmp_path: Path) -> None:
    path = str(tmp_path / "slow.duckdb")
    with duckdb.connect(path) as db:
        db.execute(
            "CREATE VIEW slow AS SELECT sum(a.range * b.range % 7)::BIGINT AS n FROM range(10000000) a, range(10000000) b"
        )
    await assert_is_stopped(DuckDB(path).provider(grants={"main.slow": SELECT}), "SELECT * FROM d.main.slow")


@pytest.mark.parametrize("seconds", [0, -1, float("inf"), float("nan")])
def test_query_time_is_positive(seconds: float) -> None:
    with pytest.raises(ValueError, match="positive"):
        Limits(query_time=seconds)
