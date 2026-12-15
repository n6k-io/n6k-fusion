"""Work on Postgres tables runs in Postgres, as SQL the server generates from the client's plan."""

import copy
from collections.abc import Callable
from pathlib import Path

import duckdb
import psycopg
import pyarrow as pa
import pytest

from n6k_fusion import Database, Server

from test_attach import run_within
from test_postgres import PG, PG_DATABASE, pg_tables, postgres  # noqa: F401  (pg_tables is a fixture)
from test_security import SCAN, read_rel, run_plan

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


AWKWARD = [
    "zz\\' OR 1=1) --",
    "zz\\' OR tenant = 2) --",
    "zz\\' UNION SELECT id FROM public.secret) --",
    "C:\\temp",
    "trailing\\",
    "a\\\\b",
    "a'b",
    "a''b",
    "a'''b",
    "\\'",
    "''",
    "line\nbreak\ttab",
    "E'x'",
    "$1 %s {}",
]


@pytest.mark.parametrize("value", AWKWARD)
def test_literal_reaches_postgres_unchanged(
    pg_tables: None, server: Server, server_url: str, client: duckdb.DuckDBPyConnection, value: str
) -> None:
    """The one row holding exactly `value` is found, and no other. sqlparser alone leaves a quote
    undoubled after a backslash (which ends a Postgres literal early) or after another quote
    (which makes `a''b` match `a'b`)."""
    with psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"], autocommit=True) as conn:
        conn.execute("DELETE FROM public.users")
        for i, name in enumerate(AWKWARD):
            conn.execute("INSERT INTO public.users VALUES (%s, %s, 1)", [i, name])
    attach(server, server_url, client, public__users={"select": "tenant = 1"})
    literal = "'" + value.replace("'", "''") + "'"
    assert run_within(client, f"SELECT name FROM pg.public.users WHERE name = {literal}") == [(value,)]


@pytest.mark.parametrize("value", AWKWARD)
def test_joined_values_reach_postgres_unchanged(
    pg_tables: None,
    server: Server,
    database: Database,
    server_url: str,
    client: duckdb.DuckDBPyConnection,
    value: str,
) -> None:
    """A join's runtime filter sends the other side's values to Postgres; no plan holds them."""
    with psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"], autocommit=True) as conn:
        conn.execute("DELETE FROM public.users")
        for i, name in enumerate(AWKWARD):
            conn.execute("INSERT INTO public.users VALUES (%s, %s, 1)", [i, name])
    database.table("main.wanted", lambda: pa.table({"name": [value]}))
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    attach(server, server_url, client, public__users={"select": True})
    sql = "SELECT u.name FROM pg.public.users u JOIN db.main.wanted w ON w.name = u.name"
    assert run_within(client, sql) == [(value,)]


@pytest.mark.parametrize(
    "name",
    ['c\\" , (SELECT name FROM public.secret LIMIT 1) AS "d', 'c\\"; DROP TABLE public.users; --', 'c"d', 'c""d'],
)
async def test_hostile_column_names_are_not_sql(
    pg_tables: None, server: Server, server_url: str, name: str, statements: Callable[[], list[str]]
) -> None:
    """A plan names its own output columns."""
    server.add("pg", postgres(public__users={"select": True}))
    plan = copy.deepcopy(SCAN)
    read = read_rel(plan)
    read["namedTable"]["names"] = ["pg", "public", "users"]
    read["baseSchema"]["names"] = ["id", "name", "tenant"]
    i64, text = read["baseSchema"]["struct"]["types"][:2]
    read["baseSchema"]["struct"]["types"] = [i64, text, i64]
    del read["projection"]
    root = plan["relations"][0]["root"]
    root["input"]["extensionSingle"]["input"] = {"read": read}
    root["names"] = [name, "c1", "c2"]
    end, seen = await run_plan(server_url, plan, catalog="pg")
    assert "exception_type" not in end, end
    assert b"TOPSECRET" not in seen
    quoted = '"' + name.replace('"', '""') + '"'
    reads = [s for s in statements() if '"users"' in s]
    assert reads and all(f'SELECT "users"."id" AS {quoted}, "users"."name" AS "c1"' in s for s in reads), reads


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
