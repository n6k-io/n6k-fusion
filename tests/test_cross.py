"""One query across databases open on the same socket (`catalog_plans`)."""

import duckdb
import psycopg
import pyarrow as pa
import pytest
from helpers import add_postgres, run_within
from n6k_fusion import PythonDatabase, Server
from test_pushdown import explain

TENANTS = pa.table({"id": pa.array([1, 2], pa.int64()), "label": ["acme", "globex"]})
JOIN = "SELECT u.name, t.label FROM pg.public.users u JOIN db.main.tenants t ON t.id = u.tenant"


@pytest.fixture
def both(
    reset_postgres: None, server: Server, database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection
) -> duckdb.DuckDBPyConnection:
    database.table("main.tenants", lambda: TENANTS)
    add_postgres(server, "pg", public__users={"select": "tenant <> 2"})
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    client.execute(f"ATTACH 'n6k://{server_url}' AS pg (TYPE n6k)")
    return client


def test_join_across_databases(both: duckdb.DuckDBPyConnection) -> None:
    assert sorted(run_within(both, JOIN)) == [("ann", "acme"), ("cy", "acme")]


def test_join_runs_entirely_on_server(both: duckdb.DuckDBPyConnection) -> None:
    plan = explain(both, JOIN)
    assert plan.startswith("╭─ Crossing Remote") and plan.count("Crossing Remote") == 1, plan


@pytest.fixture
def moments(
    admin: psycopg.Connection,
    server: Server,
    database: PythonDatabase,
    server_url: str,
    client: duckdb.DuckDBPyConnection,
) -> duckdb.DuckDBPyConnection:
    """``pg.public.moments`` in microseconds, and ``db.fine`` in nanoseconds."""
    admin.execute("DROP TABLE IF EXISTS public.moments")
    admin.execute("CREATE TABLE public.moments (n integer, moment timestamp)")
    admin.execute("INSERT INTO public.moments VALUES (1, '1970-01-01 00:00:00.000001'), (2, '1970-01-01')")
    fine = pa.table({"m": pa.array([10, 20], pa.int32()), "moment": pa.array([1000, 1], pa.timestamp("ns"))})
    database.table("fine", lambda: fine)
    add_postgres(server, "pg", public__moments={"select": True})
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    client.execute(f"ATTACH 'n6k://{server_url}' AS pg (TYPE n6k)")
    return client


MOMENTS = "SELECT n, m FROM pg.public.moments p JOIN db.fine f ON p.moment = f.moment"


def test_join_of_coarse_and_fine_moments(moments: duckdb.DuckDBPyConnection, admin: psycopg.Connection) -> None:
    assert run_within(moments, MOMENTS) == [(1, 10)]
    admin.execute("INSERT INTO public.moments VALUES (3, '3000-01-01')")
    with pytest.raises(duckdb.Error):
        run_within(moments, MOMENTS)


@pytest.mark.parametrize(
    "where, ns",
    [
        ("moment = '1970-01-01 00:00:00.000001'::TIMESTAMP_NS", [1]),
        ("moment = '1970-01-01 00:00:00.000000001'::TIMESTAMP_NS", []),
        ("moment < '1970-01-01 00:00:00.000000001'::TIMESTAMP_NS", [2]),
        ("n = 1::UBIGINT", [1]),
        ("n::UTINYINT = 2", [2]),
        ("n < 1.5", [1]),
    ],
)
def test_postgres_compares_what_it_has_no_type_for(
    moments: duckdb.DuckDBPyConnection, where: str, ns: list[int]
) -> None:
    assert run_within(moments, f"SELECT n FROM pg.public.moments WHERE {where}") == [(n,) for n in ns]
