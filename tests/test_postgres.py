"""A Postgres database served through n6k-fusion: only granted tables, verbs and rows."""

import duckdb
import pytest
from helpers import PG, add_postgres, run_within, wait_until_open
from n6k_fusion import Postgres, Server


@pytest.fixture
def pg(
    reset_postgres: None, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> duckdb.DuckDBPyConnection:
    add_postgres(server, "pg", public__users={"select": True}, public__orders={"select": True})
    client.execute(f"ATTACH 'n6k://{server_url}' AS pg (TYPE n6k)")
    return client


def test_select(pg: duckdb.DuckDBPyConnection) -> None:
    assert run_within(pg, "SELECT id, name FROM pg.public.users ORDER BY id") == [(1, "ann"), (2, "bob"), (3, "cy")]


def test_filter_and_aggregate(pg: duckdb.DuckDBPyConnection) -> None:
    assert run_within(pg, "SELECT count(*), sum(total) FROM pg.public.orders WHERE user_id = 3") == [(2, 10.0)]


def test_grant_for_missing_table_fails_at_opening(reset_postgres: None, server: Server) -> None:
    with pytest.raises(ValueError, match="public.nope"):
        add_postgres(server, "pg", public__nope={"select": True})
        wait_until_open(server)


def test_unreachable_server_fails_at_opening(server: Server) -> None:
    bad = Postgres(host=PG["host"], port=1, user=PG["user"], database=PG["database"], sslmode="disable", grants={})
    with pytest.raises(ValueError, match=r"cannot connect to postgres \(sslmode=disable\)"):
        server.add("pg", bad, grants={})
        wait_until_open(server)


def test_why_a_connection_fails_is_told(reset_postgres: None, server: Server) -> None:
    bad = Postgres(host=PG["host"], user=PG["user"], database="n6k_nowhere", sslmode="disable", grants={})
    with pytest.raises(ValueError, match='database "n6k_nowhere" does not exist'):
        server.add("pg", bad, grants={})
        wait_until_open(server)


def test_what_postgres_says_is_told_as_its_own(pg: duckdb.DuckDBPyConnection) -> None:
    said = r"pg \(public.orders\): postgres said: division by zero \(SQLSTATE 22012\)"
    with pytest.raises(duckdb.Error, match=said) as raised:
        run_within(pg, "SELECT total / 0 FROM pg.public.orders")
    assert type(raised.value) is duckdb.Error
