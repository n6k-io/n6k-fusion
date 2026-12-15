"""What one transaction may write. Python tables: one write, on its own. Postgres: one database, freely.
Spoken frame by frame, so that a client's own rules do not stand in for the server's."""

import json
from collections.abc import AsyncIterator

import psycopg
import pytest
import websockets
from n6k_protocol import pack_frame

from n6k_fusion import Database, Server

from test_postgres import pg_tables, postgres  # noqa: F401  (pg_tables is a fixture)
from test_postgres_transactions import admin, settles  # noqa: F401  (admin is a fixture)
from test_security import SCAN, read_rel
from test_shared_transactions import Client, users, users_plan
from test_wire import hello, recv
from test_write_catalog import Table, insert, run, write_plan

NS = {"db": 1, "other": 2, "pg": 3, "pg2": 4}
USERS = {"select": True, "insert": True, "update": True, "delete": True}


@pytest.fixture
def python(database: Database) -> Table:
    return Table(database)


@pytest.fixture
def other(server: Server) -> Table:
    database = Database()
    table = Table(database)
    server.add("other", database)
    return table


@pytest.fixture
async def client(
    admin: psycopg.Connection, python: Table, other: Table, server: Server, server_url: str
) -> AsyncIterator[Client]:
    for name in ("pg", "pg2"):
        server.add(name, postgres(public__users=USERS))
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        for catalog, ns in NS.items():
            await ws.send(pack_frame({"t": 15, "ns": ns, "catalog": catalog, "capabilities": ["catalog_plans"]}))
            assert (await recv(ws))[0]["t"] == 16
        yield Client(ws)


def read_plan(catalog: str) -> str:
    plan = json.loads(json.dumps(SCAN))
    read_rel(plan)["namedTable"]["names"] = [catalog, "main", "items"]
    return json.dumps(plan)


async def do(client: Client, link: tuple[int, int], what: str, on: str) -> str | None:
    if on.startswith("pg"):
        if what == "read":
            plan = users_plan().replace('"pg"', f'"{on}"')
            return await run(client, link, plan)
        return await client.insert_user(link, catalog=on)
    if what == "read":
        return await run(client, link, read_plan(on))
    if what == "insert":
        return await insert(client, link, on)
    return await run(client, link, write_plan(what, on))


REFUSED = [
    # A Python write, then anything on that database.
    (("insert", "db"), ("insert", "db"), "does not support transactions"),
    (("insert", "db"), ("update", "db"), "does not support transactions"),
    (("delete", "db"), ("read", "db"), "does not support transactions"),
    (("update", "db"), ("read", "db"), "does not support transactions"),
    # A Python write and another database's.
    (("insert", "db"), ("insert", "other"), "does not support transactions"),
    (("insert", "db"), ("insert", "pg"), "does not support transactions"),
    (("insert", "pg"), ("insert", "db"), "does not support transactions"),
    (("insert", "pg"), ("delete", "db"), "does not support transactions"),
    # Two that have transactions, but not two-phase commit.
    (("insert", "pg"), ("insert", "pg2"), "two-phase commit"),
]


@pytest.mark.parametrize("links", ["one link", "a link each"])
@pytest.mark.parametrize(("first", "second", "why"), REFUSED)
async def test_refused_and_nothing_is_saved(
    client: Client,
    admin: psycopg.Connection,
    python: Table,
    other: Table,
    first: tuple[str, str],
    second: tuple[str, str],
    why: str,
    links: str,
) -> None:
    link = await client.link(NS["db"], "a")
    then = link if links == "one link" else await client.link(NS["other"], "a")
    assert await do(client, link, *first) is None
    error = await do(client, then, *second)
    assert error and why in error, error
    if then != link:
        assert await client.end(link, "COMMIT")
    assert settles(admin)
    assert users(admin) == 3 and python.untouched() and other.untouched()


ALLOWED = [
    [("read", "db"), ("insert", "db")],
    [("read", "pg"), ("insert", "db"), ("read", "pg"), ("read", "other")],
    [("read", "db"), ("insert", "pg"), ("read", "pg"), ("read", "db")],
]


@pytest.mark.parametrize("steps", ALLOWED, ids=lambda s: " ".join("-".join(x) for x in s))
async def test_allowed(client: Client, admin: psycopg.Connection, python: Table, steps: list[tuple[str, str]]) -> None:
    link = await client.link(NS["db"], "a")
    for step in steps:
        assert await do(client, link, *step) is None, step
    assert await client.end(link, "COMMIT") is None
    wrote_postgres = ("insert", "pg") in steps
    assert users(admin) == 3 + wrote_postgres
    assert len(python.insert.calls) == 1 - wrote_postgres


async def test_transactions_do_not_count_together(client: Client, python: Table) -> None:
    for txn in ("a", "b"):
        link = await client.link(NS["db"], txn)
        assert await do(client, link, "insert", "db") is None
        if txn == "a":
            first = link
    assert await client.end(first, "COMMIT") is None
    assert await client.end(link, "COMMIT") is None
    assert len(python.insert.calls) == 2


async def test_commit_that_postgres_refuses(client: Client, admin: psycopg.Connection) -> None:
    """A deferred constraint is checked only at COMMIT."""
    admin.execute("""
        ALTER TABLE public.users ADD CONSTRAINT one_name UNIQUE (name) DEFERRABLE INITIALLY DEFERRED;
        INSERT INTO public.users VALUES (40, 'dee', 1);
    """)
    link = await client.link(NS["pg"], "a")
    assert await client.insert_user(link) is None
    error = await client.end(link, "COMMIT")
    assert error and "Constraint" in error and "one_name" in error
    assert users(admin) == 4 and settles(admin)
