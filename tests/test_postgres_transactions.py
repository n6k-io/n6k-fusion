"""A client's transaction is one Postgres transaction: one snapshot, and nothing left behind."""

import threading
from collections.abc import Callable

import duckdb
import psycopg
import pyarrow as pa
import pytest
from helpers import (
    PG,
    PG_DATABASE,
    Cut,
    add_postgres,
    assert_eventually_equals,
    count_open_transactions,
    run_within,
    settles,
)
from n6k_fusion import PythonDatabase, Server

GRANTS = {"public__users": {"select": True}, "public__orders": {"select": True}}
COUNT = "SELECT count(*) FROM pg.public.users"


@pytest.fixture
def pg(
    admin: psycopg.Connection, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> duckdb.DuckDBPyConnection:
    add_postgres(server, "pg", **GRANTS)
    client.execute(f"ATTACH 'n6k://{server_url}' AS pg (TYPE n6k)")
    return client


def test_reads_in_a_transaction_agree(pg: duckdb.DuckDBPyConnection, admin: psycopg.Connection) -> None:
    pg.execute("BEGIN")
    assert run_within(pg, COUNT) == [(3,)]
    admin.execute("INSERT INTO public.users VALUES (4, 'dee', 1)")
    admin.execute("INSERT INTO public.orders VALUES (14, 4, 1.0)")
    assert run_within(pg, COUNT) == [(3,)]
    assert run_within(pg, "SELECT count(*) FROM pg.public.orders") == [(4,)]
    run_within(pg, "COMMIT")
    assert run_within(pg, COUNT) == [(4,)]
    assert settles(admin)


def test_reads_through_two_databases_agree(
    pg: duckdb.DuckDBPyConnection, admin: psycopg.Connection, database: PythonDatabase, server_url: str
) -> None:
    database.table("main.one", lambda: pa.table({"k": pa.array([1], pa.int64())}))
    pg.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    pg.execute("BEGIN")
    assert run_within(pg, COUNT) == [(3,)]
    admin.execute("INSERT INTO public.users VALUES (4, 'dee', 1)")
    joined = run_within(pg, "SELECT count(*) FROM db.main.one o JOIN pg.public.users u ON o.k = o.k")
    run_within(pg, "COMMIT")
    assert joined == [(3,)]


def test_two_scans_in_one_statement_agree(
    pg: duckdb.DuckDBPyConnection, admin: psycopg.Connection, server: Server, server_url: str
) -> None:
    """Two served databases and DataFusion joining them: scans interleave on one connection each."""
    add_postgres(server, "again", **GRANTS)
    pg.execute(f"ATTACH 'n6k://{server_url}' AS again (TYPE n6k)")
    admin.execute("INSERT INTO public.users SELECT g, 'u' || g, 1 FROM generate_series(10, 30000) g")
    pg.execute("BEGIN")
    sql = "SELECT count(*) FROM pg.public.users a JOIN again.public.users b ON a.id = b.id"
    assert run_within(pg, sql) == [(29994,)]
    both = "SELECT (SELECT count(*) FROM pg.public.users), x.name FROM pg.public.users x WHERE x.id < 3 ORDER BY x.id"
    assert run_within(pg, both) == [(29994, "ann"), (29994, "bob")]
    run_within(pg, "COMMIT")
    assert settles(admin)


@pytest.mark.integration
def test_large_read_in_a_transaction(pg: duckdb.DuckDBPyConnection, admin: psycopg.Connection) -> None:
    admin.execute("TRUNCATE public.users")
    admin.execute("INSERT INTO public.users SELECT g, 'user ' || g, g % 7 FROM generate_series(1, 1000000) g")
    pg.execute("BEGIN")
    got = run_within(pg, "SELECT count(*), sum(id)::BIGINT, count(DISTINCT name) FROM (FROM pg.public.users OFFSET 0)")
    assert got == [(1000000, 500000500000, 1000000)]
    run_within(pg, "COMMIT")


@pytest.mark.parametrize("end", ["COMMIT", "ROLLBACK"])
def test_ends_with_the_clients(pg: duckdb.DuckDBPyConnection, admin: psycopg.Connection, end: str) -> None:
    pg.execute("BEGIN")
    run_within(pg, COUNT)
    assert count_open_transactions(admin) == 1
    run_within(pg, end)
    assert settles(admin)


def test_autocommit_read_opens_none(pg: duckdb.DuckDBPyConnection, statements: Callable[[], list[str]]) -> None:
    run_within(pg, COUNT)
    assert not [s for s in statements() if "BEGIN" in s]


def test_error_rolls_back(pg: duckdb.DuckDBPyConnection, admin: psycopg.Connection) -> None:
    admin.execute("ALTER TABLE public.orders RENAME TO orders_gone")
    try:
        pg.execute("BEGIN")
        run_within(pg, COUNT)
        with pytest.raises(duckdb.Error, match="orders"):
            run_within(pg, "SELECT * FROM pg.public.orders")
        assert settles(admin)
    finally:
        admin.execute("ALTER TABLE public.orders_gone RENAME TO orders")


def test_disconnect_rolls_back(
    admin: psycopg.Connection,
    server: Server,
    server_url: str,
    client: duckdb.DuckDBPyConnection,
    through: Callable[[str], Cut],
) -> None:
    add_postgres(server, "pg", **GRANTS)
    cut = through(f"n6k://{server_url}")
    client.execute(f"ATTACH '{cut.url}' AS pg (TYPE n6k)")
    client.execute("BEGIN")
    run_within(client, COUNT)
    assert count_open_transactions(admin) == 1
    cut.leave()
    assert settles(admin)


def test_interrupt_stops_the_query(pg: duckdb.DuckDBPyConnection, admin: psycopg.Connection) -> None:
    """The table is locked, so the read waits in Postgres until it is cancelled."""
    with psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"]) as locker:
        pg.execute("BEGIN")
        run_within(pg, "SELECT count(*) FROM pg.public.orders")
        locker.execute("LOCK TABLE public.users IN ACCESS EXCLUSIVE MODE")

        def waiting() -> object:
            sql = "SELECT count(*) FROM pg_stat_activity WHERE datname = %s AND wait_event_type = 'Lock'"
            return admin.execute(sql, [PG_DATABASE]).fetchone()

        def interrupt() -> None:
            assert_eventually_equals(waiting, (1,))
            pg.interrupt()

        interrupting = threading.Thread(target=interrupt)
        interrupting.start()
        with pytest.raises(duckdb.InterruptException):
            run_within(pg, COUNT)
        interrupting.join()
        assert_eventually_equals(waiting, (0,))
    assert settles(admin)


def test_open_transactions_do_not_hold_up_reads(pg: duckdb.DuckDBPyConnection, admin: psycopg.Connection) -> None:
    """More of them than the pool for reads has connections."""
    cursors = [pg.cursor() for _ in range(12)]
    for cursor in cursors:
        cursor.execute("BEGIN")
        run_within(cursor, COUNT)
    assert count_open_transactions(admin) == 12
    assert run_within(pg, COUNT) == [(3,)]
    for cursor in cursors:
        run_within(cursor, "ROLLBACK")
    assert settles(admin)


def test_connection_closes_with_its_transaction(pg: duckdb.DuckDBPyConnection, admin: psycopg.Connection) -> None:
    def connections() -> object:
        sql = "SELECT count(*) FROM pg_stat_activity WHERE datname = %s AND application_name = 'n6k-fusion transaction'"
        return admin.execute(sql, [PG_DATABASE]).fetchone()

    for end in ["COMMIT", "ROLLBACK"] * 3:
        pg.execute("BEGIN")
        run_within(pg, COUNT)
        assert connections() != (0,)
        run_within(pg, end)
    assert_eventually_equals(connections, (0,))


def test_python_only_transaction_opens_none(
    pg: duckdb.DuckDBPyConnection, database: PythonDatabase, server_url: str, admin: psycopg.Connection
) -> None:
    database.table("main.t", lambda: pa.table({"x": [1]}))
    pg.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    pg.execute("BEGIN")
    assert run_within(pg, "SELECT * FROM db.main.t") == [(1,)]
    assert count_open_transactions(admin) == 0
    run_within(pg, "COMMIT")
