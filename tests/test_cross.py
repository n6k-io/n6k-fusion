"""One query across databases open on the same socket (`catalog_plans`)."""

import copy

import duckdb
import pyarrow as pa
import pytest
import websockets
from n6k_protocol import pack_frame

from n6k_fusion import Database, Server

from test_attach import run_within
from test_postgres import pg_tables, postgres  # noqa: F401  (pg_tables is a fixture)
from test_pushdown import explain
from test_security import SCAN, assert_refused, read_rel, run_plan
from test_wire import SCAN_ITEMS, hello, recv

TENANTS = pa.table({"id": pa.array([1, 2], pa.int64()), "label": ["acme", "globex"]})
JOIN = (
    "SELECT u.name, t.label FROM pg.public.users u JOIN db.main.tenants t ON t.id = u.tenant"
)


@pytest.fixture
def both(pg_tables: None, server: Server, database: Database, server_url: str, client: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyConnection:
    database.table("main.tenants", lambda: TENANTS)
    server.add("pg", postgres(public__users={"select": "tenant <> 2"}))
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    client.execute(f"ATTACH 'n6k://{server_url}' AS pg (TYPE n6k)")
    return client


def test_join_across_databases(both: duckdb.DuckDBPyConnection) -> None:
    assert sorted(run_within(both, JOIN)) == [("ann", "acme"), ("cy", "acme")]


def test_join_runs_entirely_on_server(both: duckdb.DuckDBPyConnection) -> None:
    plan = explain(both, JOIN)
    assert plan.startswith("╭─ Crossing Remote") and plan.count("Crossing Remote") == 1, plan


async def test_open_ack_offers_catalog_plans(server: Server, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await ws.send(pack_frame({"t": 15, "ns": 1, "catalog": "db", "capabilities": ["catalog_plans"]}))
        assert (await recv(ws))[0]["capabilities"] == ["catalog_plans"]


async def test_database_not_open_on_socket_is_unreachable(server: Server, database: Database, server_url: str) -> None:
    database.table("main.items", lambda: SCAN_ITEMS)
    other = Database()
    other.table("main.items", lambda: SCAN_ITEMS)
    server.add("other", other)
    plan = copy.deepcopy(SCAN)
    read_rel(plan)["namedTable"]["names"] = ["other", "main", "items"]
    assert_refused(*await run_plan(server_url, plan))
