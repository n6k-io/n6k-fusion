"""One query across databases open on the same socket (`catalog_plans`)."""

import duckdb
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
