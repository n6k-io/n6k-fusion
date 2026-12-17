"""A Postgres database served through n6k-fusion: only granted tables, verbs and rows."""

import duckdb
import pytest
from helpers import PG, add_postgres, finalize, run_within
from n6k_fusion import Postgres, Server


@pytest.fixture
def pg(
    pg_tables: None, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> duckdb.DuckDBPyConnection:
    add_postgres(server, "pg", public__users={"select": True}, public__orders={"select": True})
    client.execute(f"ATTACH 'n6k://{server_url}' AS pg (TYPE n6k)")
    return client


def test_select(pg: duckdb.DuckDBPyConnection) -> None:
    assert run_within(pg, "SELECT id, name FROM pg.public.users ORDER BY id") == [(1, "ann"), (2, "bob"), (3, "cy")]


def test_filter_and_aggregate(pg: duckdb.DuckDBPyConnection) -> None:
    assert run_within(pg, "SELECT count(*), sum(total) FROM pg.public.orders WHERE user_id = 3") == [(2, 10.0)]


def test_grant_for_missing_table_fails_at_opening(pg_tables: None, server: Server) -> None:
    with pytest.raises(ValueError, match="public.nope"):
        add_postgres(server, "pg", public__nope={"select": True})
        finalize(server)


def test_unreachable_server_fails_at_opening(server: Server) -> None:
    bad = Postgres(host=PG["host"], port=1, user=PG["user"], database=PG["database"], sslmode="disable", grants={})
    with pytest.raises(ValueError, match="pg"):
        server.add("pg", bad, grants={})
        finalize(server)


def test_why_a_connection_fails_is_told(pg_tables: None, server: Server) -> None:
    bad = Postgres(host=PG["host"], user=PG["user"], database="n6k_nowhere", sslmode="disable", grants={})
    with pytest.raises(ValueError, match='database "n6k_nowhere" does not exist'):
        server.add("pg", bad, grants={})
        finalize(server)
