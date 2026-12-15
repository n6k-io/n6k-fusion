"""A Postgres database served through n6k-fusion: only granted tables, verbs and rows."""


import duckdb
import pytest
from helpers import PG, postgres, run_within
from n6k_fusion import Postgres, Server


@pytest.fixture
def pg(pg_tables: None, server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyConnection:
    server.add("pg", postgres(public__users={"select": True}, public__orders={"select": True}))
    client.execute(f"ATTACH 'n6k://{server_url}' AS pg (TYPE n6k)")
    return client


def test_select(pg: duckdb.DuckDBPyConnection) -> None:
    assert run_within(pg, "SELECT id, name FROM pg.public.users ORDER BY id") == [(1, "ann"), (2, "bob"), (3, "cy")]


def test_filter_and_aggregate(pg: duckdb.DuckDBPyConnection) -> None:
    assert run_within(pg, "SELECT count(*), sum(total) FROM pg.public.orders WHERE user_id = 3") == [(2, 10.0)]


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
