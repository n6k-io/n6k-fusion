"""A Postgres database served through n6k-fusion: only granted tables, verbs and rows."""

import copy
import getpass
from collections.abc import Iterator

import duckdb
import psycopg
import pytest

from n6k_fusion import Postgres, Server

from test_attach import run_within
from test_security import SCAN, assert_refused, read_rel, run_plan

PG_DATABASE = "n6k_fusion_test"
PG = {"host": "localhost", "port": 5432, "user": getpass.getuser(), "password": "", "database": PG_DATABASE}

SETUP = """
DROP TABLE IF EXISTS public.users, public.orders, public.secret;
CREATE TABLE public.users (id bigint PRIMARY KEY, name text, tenant bigint);
CREATE TABLE public.orders (oid bigint PRIMARY KEY, user_id bigint, total double precision);
CREATE TABLE public.secret (id bigint, name text, price double precision, cat text);
INSERT INTO public.users VALUES (1, 'ann', 1), (2, 'bob', 2), (3, 'cy', 1);
INSERT INTO public.orders VALUES (10, 1, 5.0), (11, 3, 7.5), (12, 3, 2.5), (13, 2, 100.0);
INSERT INTO public.secret VALUES (1, 'TOPSECRET-7f3a', 1.0, 'x');
"""


@pytest.fixture
def pg_tables() -> Iterator[None]:
    with psycopg.connect(host=PG["host"], dbname="postgres", user=PG["user"], autocommit=True) as admin:
        exists = admin.execute("SELECT 1 FROM pg_database WHERE datname = %s", [PG_DATABASE]).fetchone()
        if exists is None:
            admin.execute(f"CREATE DATABASE {PG_DATABASE}")
        # Statements on this test database only, so tests can read what reached Postgres.
        admin.execute(f"ALTER DATABASE {PG_DATABASE} SET log_statement = 'all'")
    with psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"], autocommit=True) as conn:
        conn.execute("SET lock_timeout = '5s'")
        conn.execute(SETUP)
    yield


def postgres(**grants: dict[str, object]) -> Postgres:
    return Postgres(**PG, sslmode="disable", grants={k.replace("__", "."): v for k, v in grants.items()})


@pytest.fixture
def pg(pg_tables: None, server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyConnection:
    server.add("pg", postgres(public__users={"select": True}, public__orders={"select": True}))
    client.execute(f"ATTACH 'n6k://{server_url}' AS pg (TYPE n6k)")
    return client


def test_select(pg: duckdb.DuckDBPyConnection) -> None:
    assert run_within(pg, "SELECT id, name FROM pg.public.users ORDER BY id") == [(1, "ann"), (2, "bob"), (3, "cy")]


def test_filter_and_aggregate(pg: duckdb.DuckDBPyConnection) -> None:
    assert run_within(pg, "SELECT count(*), sum(total) FROM pg.public.orders WHERE user_id = 3") == [(2, 10.0)]


def test_only_granted_tables_are_listed(pg: duckdb.DuckDBPyConnection) -> None:
    tables = pg.execute("SELECT table_name FROM duckdb_tables() WHERE database_name = 'pg' ORDER BY 1").fetchall()
    assert tables == [("orders",), ("users",)]


async def test_ungranted_table_is_not_reachable(pg_tables: None, server: Server, server_url: str) -> None:
    server.add("pg", postgres(public__users={"select": True}))
    plan = copy.deepcopy(SCAN)
    read_rel(plan)["namedTable"]["names"] = ["pg", "public", "secret"]
    assert_refused(*await run_plan(server_url, plan, catalog="pg"))


def test_grant_filter_hides_rows(
    pg_tables: None, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    server.add("pg", postgres(public__users={"select": "tenant = 1"}))
    client.execute(f"ATTACH 'n6k://{server_url}' AS pg (TYPE n6k)")
    assert run_within(client, "SELECT id FROM pg.public.users ORDER BY id") == [(1,), (3,)]
    assert run_within(client, "SELECT count(*) FROM pg.public.users WHERE tenant = 2") == [(0,)]


def test_read_only(pg: duckdb.DuckDBPyConnection) -> None:
    with pytest.raises(duckdb.Error):
        run_within(pg, "INSERT INTO pg.public.users VALUES (9, 'zed', 1)")
    with psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"]) as conn:
        assert conn.execute("SELECT count(*) FROM public.users").fetchone() == (3,)


def test_grants_are_required(pg_tables: None) -> None:
    with pytest.raises(TypeError):
        Postgres(**PG, sslmode="disable")  # type: ignore[call-arg]


def test_grant_for_missing_table_fails_at_add(pg_tables: None, server: Server) -> None:
    with pytest.raises(ValueError, match="public.nope"):
        server.add("pg", postgres(public__nope={"select": True}))


def test_unreachable_server_fails_at_add(server: Server) -> None:
    bad = Postgres(**{**PG, "port": 1}, sslmode="disable", grants={"public.users": {"select": True}})
    with pytest.raises(ValueError, match="pg"):
        server.add("pg", bad)
