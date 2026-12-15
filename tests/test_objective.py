"""docs/objective.md: where work runs, never silently wrong, and all or nothing."""

from collections.abc import AsyncIterator, Callable

import duckdb
import psycopg
import pyarrow as pa
import pytest
import websockets
from n6k_protocol import pack_frame

from n6k_fusion import Database, Server

import plans
from test_attach import run_within
from test_federation import statements  # noqa: F401  (a fixture)
from test_postgres import pg_tables, postgres  # noqa: F401  (pg_tables is a fixture)
from test_postgres_transactions import admin, settles  # noqa: F401  (admin is a fixture)
from test_shared_transactions import Client
from test_updates import Hooks
from test_wire import hello, open_ns, recv
from test_write_catalog import run

Attach = Callable[..., duckdb.DuckDBPyConnection]


@pytest.fixture
def attach(admin: psycopg.Connection, server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> Attach:
    def attach(**grants: dict[str, object]) -> duckdb.DuckDBPyConnection:
        server.add("pg", postgres(**grants))
        client.execute(f"ATTACH 'n6k://{server_url}' AS pg (TYPE n6k)")
        return client

    return attach


# Where work runs


def test_function_the_provider_has_runs_there(attach: Attach, statements: Callable[[], list[str]]) -> None:
    client = attach(public__users={"select": True})
    assert sorted(run_within(client, "SELECT upper(name) FROM pg.public.users WHERE id > 1")) == [("BOB",), ("CY",)]
    [sent] = [s for s in statements() if '"users"' in s]
    assert "upper(" in sent and "> 1" in sent, sent


def test_function_only_the_client_has_runs_there(attach: Attach, statements: Callable[[], list[str]]) -> None:
    client = attach(public__users={"select": True})
    assert sorted(run_within(client, "SELECT reverse(name) FROM pg.public.users WHERE id > 1")) == [("bob",), ("yc",)]
    [sent] = [s for s in statements() if '"users"' in s]
    assert "reverse" not in sent and "> 1" in sent, sent


# Never silently wrong


async def test_update_that_does_not_fit_its_column_is_an_error(database: Database, server_url: str) -> None:
    rows = pa.table({"id": pa.array([1], pa.int64()), "small": pa.array([5], pa.int8())})
    hooks = Hooks()
    database.table("main.items", lambda: rows, primary_keys=["id"], on_update=hooks.update)
    plan = plans.change(
        "update",
        plans.Functions(),
        targetColumns=["id", "small"],
        condition=None,
        setColumns=["small"],
        values=[plans.literal("i64", 300)],
    )
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await open_ns(ws)
        client = Client(ws)
        link = await client.link(1, None)
        error = await run(client, link, plan) or await client.end(link, "COMMIT")
    assert hooks.updates == []
    assert error and "300" in error


TOO_LONG = "12345678901234567.89"
NUMERICS = ["numeric", "numeric(50,2)"]


@pytest.fixture(params=NUMERICS)
def amounts(request: pytest.FixtureRequest, admin: psycopg.Connection) -> psycopg.Connection:
    admin.execute("SET client_min_messages = warning")
    admin.execute(f"DROP TABLE IF EXISTS public.amounts; CREATE TABLE public.amounts (n integer, amount {request.param})")
    return admin


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT amount FROM pg.public.amounts",
        "SELECT n FROM pg.public.amounts WHERE amount > 1",
        "SELECT sum(amount) FROM pg.public.amounts",
    ],
    ids=["read", "filter", "sum"],
)
def test_numeric_that_does_not_fit_is_an_error(amounts: psycopg.Connection, attach: Attach, sql: str) -> None:
    amounts.execute(f"INSERT INTO public.amounts VALUES (1, 1.25), (2, {TOO_LONG})")
    client = attach(public__amounts={"select": True})
    with pytest.raises(duckdb.Error, match="amount"):
        run_within(client, sql)
    assert run_within(client, "SELECT count(n) FROM pg.public.amounts") == [(2,)]


def test_numerics_that_fit_are_served(amounts: psycopg.Connection, attach: Attach) -> None:
    amounts.execute("INSERT INTO public.amounts VALUES (1, 0.1), (2, NULL), (3, 'NaN'), (4, 123456789012.34), (5, -0.25)")
    stored = amounts.execute("SELECT n, amount::float8 FROM public.amounts ORDER BY n").fetchall()
    client = attach(public__amounts={"select": True})
    assert str(run_within(client, "SELECT * FROM pg.public.amounts ORDER BY n")) == str(stored)


def test_hidden_numeric_that_does_not_fit_is_not_told_of(amounts: psycopg.Connection, attach: Attach) -> None:
    amounts.execute(f"INSERT INTO public.amounts VALUES (1, 1.25), (2, {TOO_LONG})")
    client = attach(public__amounts={"select": "n = 1"})
    assert run_within(client, "SELECT amount FROM pg.public.amounts WHERE amount > 1") == [(1.25,)]


# All or nothing

WRITES = {"select": True, "insert": True}


@pytest.fixture
async def two(admin: psycopg.Connection, server: Server, server_url: str) -> AsyncIterator[Client]:
    """A client with two Postgres databases open: `people` is written through one, `others` through the other."""
    prepared = admin.execute("SHOW max_prepared_transactions").fetchone()
    if prepared == ("0",):
        pytest.fail("Postgres has two-phase commit off: set max_prepared_transactions and restart it")
    admin.execute("""
        SET client_min_messages = warning;
        DROP TABLE IF EXISTS public.people, public.others;
        CREATE TABLE public.people (id bigint UNIQUE DEFERRABLE INITIALLY DEFERRED, name text, tenant bigint);
        CREATE TABLE public.others (id bigint UNIQUE DEFERRABLE INITIALLY DEFERRED, name text, tenant bigint);
    """)
    server.add("pg", postgres(public__people=WRITES))
    server.add("pg2", postgres(public__others=WRITES))
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        for ns, catalog in ((1, "pg"), (2, "pg2")):
            await ws.send(pack_frame({"t": 15, "ns": ns, "catalog": catalog, "capabilities": ["catalog_plans"]}))
            assert (await recv(ws))[0]["t"] == 16
        yield Client(ws)


def counts(admin: psycopg.Connection) -> list[int]:
    return [admin.execute(f"SELECT count(*) FROM public.{t}".encode()).fetchone()[0] for t in ("people", "others")]  # type: ignore[index]


async def write_both(client: Client) -> str | None:
    link = await client.link(1, "a")
    for table, catalog in (("people", "pg"), ("others", "pg2")):
        if error := await client.insert_user(link, table=table, catalog=catalog):
            return error
    return await client.end(link, "COMMIT")


async def test_writes_to_two_databases_commit(two: Client, admin: psycopg.Connection) -> None:
    assert await write_both(two) is None
    assert counts(admin) == [1, 1]


@pytest.mark.parametrize("fails", ["people", "others"])
async def test_writes_to_two_databases_fail_together(two: Client, admin: psycopg.Connection, fails: str) -> None:
    admin.execute(f"INSERT INTO public.{fails} VALUES (4, 'taken', 1)".encode())
    before = counts(admin)
    assert await write_both(two)
    assert settles(admin)
    assert counts(admin) == before
    assert admin.execute("SELECT count(*) FROM pg_prepared_xacts").fetchone() == (0,)
