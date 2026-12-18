"""``sync``: changes to Postgres tables, without a restart or a new ATTACH."""

import logging
import time

import duckdb
import psycopg
import pytest
import websockets
from helpers import add_postgres, connect, count_open_transactions, hello, recv, run_within, settles
from n6k_fusion import Postgres, Server
from n6k_protocol import pack_frame

ALL = {"select": True, "insert": True, "update": True, "delete": True}
USERS = "SELECT * FROM pg.public.users ORDER BY id"


@pytest.fixture
def upstream(admin: psycopg.Connection, server: Server) -> Postgres:
    return add_postgres(server, "pg", public__users=ALL, public__orders={"select": "user_id < 3"})


@pytest.fixture
def pg(upstream: Postgres, server_url: str, client: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyConnection:
    client.execute(f"ATTACH 'n6k://{server_url}' AS pg (TYPE n6k)")
    assert len(run_within(client, USERS)) == 3
    return client


def columns(client: duckdb.DuckDBPyConnection, table: str = "pg.public.users") -> list[tuple[object, object]]:
    return [(c[0], c[1]) for c in run_within(client, f"DESCRIBE {table}")]


def wait_for_columns(
    client: duckdb.DuckDBPyConnection, expected: list[tuple[object, object]], table: str = "pg.public.users"
) -> None:
    """The client drops what it knew when the server's notice reaches it, just after `sync` returns."""
    deadline = time.monotonic() + 5
    while columns(client, table) != expected:
        assert time.monotonic() < deadline, columns(client, table)
        time.sleep(0.02)


def wait_for_tables(client: duckdb.DuckDBPyConnection, expected: list[tuple[object]]) -> None:
    """As ``wait_for_columns``, of which tables there are."""
    tables = "SELECT table_name FROM duckdb_tables() WHERE database_name = 'pg' ORDER BY 1"
    deadline = time.monotonic() + 5
    while (found := run_within(client, tables)) != expected:
        assert time.monotonic() < deadline, found
        time.sleep(0.02)


USER_COLUMNS: list[tuple[object, object]] = [("id", "BIGINT"), ("name", "VARCHAR"), ("tenant", "BIGINT")]
ORDER_COLUMNS: list[tuple[object, object]] = [("oid", "BIGINT"), ("user_id", "BIGINT"), ("total", "DOUBLE")]


def test_added_column(pg: duckdb.DuckDBPyConnection, admin: psycopg.Connection, upstream: Postgres) -> None:
    admin.execute("ALTER TABLE public.users ADD COLUMN age integer DEFAULT 30")
    assert columns(pg) == USER_COLUMNS
    assert run_within(pg, USERS)[0] == (1, "ann", 1)
    upstream.sync()
    assert run_within(pg, "SELECT name FROM pg.public.users WHERE id = 1") == [("ann",)]
    wait_for_columns(pg, [*USER_COLUMNS, ("age", "INTEGER")])
    assert run_within(pg, USERS)[0] == (1, "ann", 1, 30)
    run_within(pg, "INSERT INTO pg.public.users VALUES (4, 'dee', 1, 41)")
    run_within(pg, "UPDATE pg.public.users SET age = 31 WHERE id = 1")
    assert admin.execute("SELECT age FROM public.users ORDER BY id").fetchall() == [(31,), (30,), (30,), (41,)]


def test_dropped_renamed_and_retyped_columns(
    pg: duckdb.DuckDBPyConnection, admin: psycopg.Connection, upstream: Postgres
) -> None:
    admin.execute("ALTER TABLE public.users DROP COLUMN name")
    admin.execute("ALTER TABLE public.users RENAME COLUMN tenant TO owner")
    admin.execute("ALTER TABLE public.users ALTER COLUMN owner TYPE text")
    with pytest.raises(duckdb.Error):
        run_within(pg, USERS)
    upstream.sync()
    wait_for_columns(pg, [("id", "BIGINT"), ("owner", "VARCHAR")])
    assert run_within(pg, USERS) == [(1, "1"), (2, "2"), (3, "1")]


def test_client_that_attaches_later(
    pg: duckdb.DuckDBPyConnection, admin: psycopg.Connection, upstream: Postgres, server_url: str
) -> None:
    admin.execute("ALTER TABLE public.users ADD COLUMN age integer")
    upstream.sync()
    pg.execute(f"ATTACH 'n6k://{server_url}' AS again (TYPE n6k, catalog 'pg')")
    assert ("age", "INTEGER") in columns(pg, "again.public.users")


def test_open_transaction_goes_on(pg: duckdb.DuckDBPyConnection, admin: psycopg.Connection, upstream: Postgres) -> None:
    pg.execute("BEGIN")
    run_within(pg, "INSERT INTO pg.public.users VALUES (4, 'dee', 1)")
    admin.execute("ALTER TABLE public.orders ADD COLUMN paid boolean")
    upstream.sync()
    assert len(run_within(pg, USERS)) == 4
    assert count_open_transactions(admin) == 1
    run_within(pg, "COMMIT")
    assert settles(admin)
    assert admin.execute("SELECT count(*) FROM public.users").fetchone() == (4,)
    wait_for_columns(pg, [*ORDER_COLUMNS, ("paid", "BOOLEAN")], "pg.public.orders")


def test_filter_whose_column_is_gone(
    pg: duckdb.DuckDBPyConnection, admin: psycopg.Connection, upstream: Postgres, caplog: pytest.LogCaptureFixture
) -> None:
    """What reads its table fails, rather than be without its filter; the others are served."""
    admin.execute("ALTER TABLE public.orders RENAME COLUMN user_id TO buyer")
    with caplog.at_level(logging.WARNING, "n6k_fusion"):
        upstream.sync()
    assert "public.orders" in caplog.text and "user_id" in caplog.text
    told = '"pg.public.orders" cannot be served: its schema changed and no longer fits its grant'
    with pytest.raises(duckdb.Error, match=told) as refused:
        run_within(pg, "SELECT oid FROM pg.public.orders")
    assert "user_id" not in str(refused.value)
    wait_for_tables(pg, [("orders",), ("users",)])
    assert len(run_within(pg, USERS)) == 3
    admin.execute("ALTER TABLE public.orders RENAME COLUMN buyer TO user_id")
    caplog.clear()
    upstream.sync()
    assert not caplog.records
    wait_for_tables(pg, [("orders",), ("users",)])
    assert run_within(pg, "SELECT oid FROM pg.public.orders ORDER BY oid") == [(10,), (13,)]


def test_dropped_table(
    pg: duckdb.DuckDBPyConnection, admin: psycopg.Connection, upstream: Postgres, caplog: pytest.LogCaptureFixture
) -> None:
    admin.execute("DROP TABLE public.orders")
    upstream.sync()
    assert "public.orders" in caplog.text
    with pytest.raises(
        duckdb.Error, match='"pg.public.orders" cannot be served: it no longer exists in its source database'
    ):
        run_within(pg, "SELECT oid FROM pg.public.orders")
    wait_for_tables(pg, [("orders",), ("users",)])


def test_filters_on_the_context_stay_bound(
    reset_postgres: None, admin: psycopg.Connection, server: Server, host: str
) -> None:
    upstream = add_postgres(server, "d", public__users={"select": "tenant = $tenant", "insert": "tenant = $tenant"})
    ann, bob = connect(host, "ann/1"), connect(host, "bob/2")
    sql = "SELECT name FROM d.public.users ORDER BY id"
    assert run_within(ann, sql) == [("ann",), ("cy",)]
    admin.execute("ALTER TABLE public.users ADD COLUMN age integer")
    upstream.sync()
    assert run_within(ann, sql) == [("ann",), ("cy",)]
    assert run_within(bob, sql) == [("bob",)]
    with pytest.raises(duckdb.Error, match="insert policy"):
        run_within(bob, "INSERT INTO d.public.users (id, tenant) VALUES (5, 1)")


async def test_clients_are_told(
    reset_postgres: None, admin: psycopg.Connection, server: Server, server_url: str
) -> None:
    """Every session on the database, by its `ns`, of the schemas before and after; no other session."""
    admin.execute("DROP SCHEMA IF EXISTS n6k_gone CASCADE; CREATE SCHEMA n6k_gone; CREATE TABLE n6k_gone.t (x integer)")
    upstream = add_postgres(server, "pg", public__users=ALL, n6k_gone__t=ALL)
    await server.wait_until_open()
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        for ns, catalog in ((1, "db"), (2, "pg"), (3, "pg")):
            await ws.send(pack_frame({"t": 15, "ns": ns, "catalog": catalog, "capabilities": []}))
            assert (await recv(ws))[0]["t"] == 16
        admin.execute("DROP SCHEMA n6k_gone CASCADE")
        upstream.sync()
        told = [(await recv(ws))[0] for _ in range(2)]
        assert told == [{"t": 8, "op": 12, "ns": ns, "schemas": ["n6k_gone", "public"]} for ns in (2, 3)]
        await ws.send(pack_frame({"t": 6, "id": 0, "ns": 3}))
        await ws.send(pack_frame({"t": 9, "id": 1}))
        assert (await recv(ws))[0]["t"] == 10
        upstream.sync()
        assert (await recv(ws))[0]["ns"] == 2
        await ws.send(pack_frame({"t": 9, "id": 2}))
        assert (await recv(ws))[0]["t"] == 10
