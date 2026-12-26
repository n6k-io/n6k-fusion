"""Work on Postgres tables runs in Postgres, as SQL the server generates from the client's plan."""

import copy
from collections.abc import Callable

import duckdb
import psycopg
import pyarrow as pa
import pytest
from helpers import (
    AWKWARD,
    PG,
    PG_DATABASE,
    SCAN,
    PgAttach,
    Verbs,
    add_postgres,
    read_rel,
    run_plan,
    run_within,
)
from n6k_fusion import PythonDatabase, Server

JOIN = "SELECT u.name, o.total FROM pg.public.users u JOIN pg.public.orders o ON o.user_id = u.id"


def attach(server: Server, server_url: str, client: duckdb.DuckDBPyConnection, **grants: Verbs) -> None:
    add_postgres(server, "pg", **grants)
    client.execute(f"ATTACH 'n6k://{server_url}' AS pg (TYPE n6k)")


def test_join_runs_in_postgres(
    reset_postgres: None,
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
    reset_postgres: None,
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


@pytest.mark.parametrize("value", AWKWARD)
def test_literal_reaches_postgres_unchanged(
    reset_postgres: None, server: Server, server_url: str, client: duckdb.DuckDBPyConnection, value: str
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
    reset_postgres: None,
    server: Server,
    database: PythonDatabase,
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
    reset_postgres: None, server: Server, server_url: str, name: str, statements: Callable[[], list[str]]
) -> None:
    """A plan names its own output columns."""
    add_postgres(server, "pg", public__users={"select": True})
    await server.wait_until_open()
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
    reads = [s for s in statements() if '"users"' in s]
    assert reads and all(name not in s and "secret" not in s and "DROP" not in s for s in reads), reads


@pytest.mark.parametrize("value", HOSTILE)
def test_hostile_literals_arrive_as_data(
    reset_postgres: None, server: Server, server_url: str, client: duckdb.DuckDBPyConnection, value: str
) -> None:
    attach(server, server_url, client, public__users={"select": True})
    literal = "'" + value.replace("'", "''") + "'"
    sql = f"SELECT id FROM pg.public.users WHERE name = {literal}"
    if "\0" in value:
        with pytest.raises(duckdb.Error, match="string contains embedded null"):
            run_within(client, sql)
    else:
        assert run_within(client, sql) == []
    with psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"]) as conn:
        assert conn.execute("SELECT count(*) FROM public.users").fetchone() == (3,)


def test_function_the_provider_has_runs_there(pg_attach: PgAttach, statements: Callable[[], list[str]]) -> None:
    client = pg_attach(public__users={"select": True})
    assert sorted(run_within(client, "SELECT upper(name) FROM pg.public.users WHERE id > 1")) == [("BOB",), ("CY",)]
    [sent] = [s for s in statements() if '"users"' in s]
    assert "upper(" in sent and "> CAST('1' AS int8)" in sent, sent


def test_function_only_the_client_has_runs_there(pg_attach: PgAttach, statements: Callable[[], list[str]]) -> None:
    client = pg_attach(public__users={"select": True})
    assert sorted(run_within(client, "SELECT strip_accents(name) FROM pg.public.users WHERE id > 1")) == [
        ("bob",),
        ("cy",),
    ]
    [sent] = [s for s in statements() if '"users"' in s]
    assert "strip_accents" not in sent and "> CAST('1' AS int8)" in sent, sent
