"""Work on Postgres tables runs in Postgres, as SQL the server generates from the client's plan."""

from collections.abc import Callable
from pathlib import Path

import duckdb
import psycopg
import pytest

from n6k_fusion import Server

from test_attach import run_within
from test_postgres import PG, PG_DATABASE, pg_tables, postgres  # noqa: F401  (pg_tables is a fixture)

PG_LOG = Path("/opt/homebrew/var/log/postgresql@14.log")
JOIN = "SELECT u.name, o.total FROM pg.public.users u JOIN pg.public.orders o ON o.user_id = u.id"


@pytest.fixture
def statements() -> Callable[[], list[str]]:
    """The statements Postgres logged since the fixture began."""
    if not PG_LOG.exists():
        pytest.fail(f"{PG_LOG} is not readable; these tests read the statements Postgres logs")
    start = PG_LOG.stat().st_size

    def read() -> list[str]:
        with PG_LOG.open(errors="replace") as log:
            log.seek(start)
            lines = log.read().splitlines()
        return [line for line in lines if ("statement: " in line or "execute " in line) and "pg_" not in line]

    return read


def attach(server: Server, server_url: str, client: duckdb.DuckDBPyConnection, **grants: dict[str, object]) -> None:
    server.add("pg", postgres(**grants))
    client.execute(f"ATTACH 'n6k://{server_url}' AS pg (TYPE n6k)")


def test_join_runs_in_postgres(
    pg_tables: None,
    server: Server,
    server_url: str,
    client: duckdb.DuckDBPyConnection,
    statements: Callable[[], list[str]],
) -> None:
    attach(server, server_url, client, public__users={"select": True}, public__orders={"select": True})
    assert sorted(run_within(client, JOIN)) == [("ann", 5.0), ("bob", 100.0), ("cy", 2.5), ("cy", 7.5)]
    joined = [s for s in statements() if "JOIN" in s.upper() and "users" in s and "orders" in s]
    assert len(joined) == 1, statements()


def test_grant_filter_travels_with_the_join(
    pg_tables: None,
    server: Server,
    server_url: str,
    client: duckdb.DuckDBPyConnection,
    statements: Callable[[], list[str]],
) -> None:
    attach(server, server_url, client, public__users={"select": "tenant = 1"}, public__orders={"select": True})
    assert sorted(run_within(client, JOIN)) == [("ann", 5.0), ("cy", 2.5), ("cy", 7.5)]
    users_reads = [s for s in statements() if "users" in s]
    assert users_reads and all("tenant" in s for s in users_reads), statements()


HOSTILE = [
    "x' OR '1'='1",
    "a'; DROP TABLE public.users; --",
    "a\\'; DROP TABLE public.users; --",
    "/* */ ' OR 1=1 --",
    "ann\u0000",
    "\u02bc OR 1=1",
]


@pytest.mark.parametrize(
    "value",
    [
        "zz\\' OR 1=1) --",
        "zz\\' OR tenant = 2) --",
        "zz\\' UNION SELECT id FROM public.secret) --",
    ],
)
def test_backslash_cannot_end_a_literal(
    pg_tables: None, server: Server, server_url: str, client: duckdb.DuckDBPyConnection, value: str
) -> None:
    """sqlparser leaves a quote after a backslash undoubled, which ends a Postgres literal early."""
    attach(server, server_url, client, public__users={"select": "tenant = 1"})
    literal = "'" + value.replace("'", "''") + "'"
    with pytest.raises(duckdb.Error, match="n6k-fusion refuses"):
        run_within(client, f"SELECT id FROM pg.public.users WHERE name = {literal}")


@pytest.mark.parametrize("value", HOSTILE)
def test_hostile_literals_arrive_as_data(
    pg_tables: None, server: Server, server_url: str, client: duckdb.DuckDBPyConnection, value: str
) -> None:
    attach(server, server_url, client, public__users={"select": True})
    literal = "'" + value.replace("'", "''") + "'"
    try:
        rows = run_within(client, f"SELECT id FROM pg.public.users WHERE name = {literal}")
    except duckdb.Error:
        rows = []
    assert rows == []
    with psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"]) as conn:
        assert conn.execute("SELECT count(*) FROM public.users").fetchone() == (3,)
