"""One server, several named databases: each ATTACH reaches only the one it names."""

import copy

import duckdb
import pyarrow as pa
import pytest
import websockets
from n6k_protocol import pack_frame

from n6k_fusion import Database, Server

from test_attach import run_within
from test_security import SCAN, assert_refused, read_rel, run_plan
from test_wire import SCAN_ITEMS, hello, recv

A = pa.table({"id": pa.array([1], pa.int64())})
B = pa.table({"id": pa.array([2], pa.int64())})


@pytest.fixture
def two(server: Server, database: Database) -> Server:
    database.table("main.a", lambda: A)
    other = Database()
    other.table("main.b", lambda: B)
    server.add("other", other)
    return server


def tables_of(client: duckdb.DuckDBPyConnection, alias: str) -> list[tuple[object, ...]]:
    return client.execute(f"SELECT table_name FROM duckdb_tables() WHERE database_name = '{alias}'").fetchall()


def test_each_attach_sees_its_own(two: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    client.execute(f"ATTACH 'n6k://{server_url}' AS other (TYPE n6k)")
    assert tables_of(client, "db") == [("a",)]
    assert tables_of(client, "other") == [("b",)]
    assert run_within(client, "SELECT * FROM db.main.a") == [(1,)]
    assert run_within(client, "SELECT * FROM other.main.b") == [(2,)]


def test_catalog_option_picks_the_database(two: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    client.execute(f"ATTACH 'n6k://{server_url}' AS mine (TYPE n6k, catalog 'other')")
    assert tables_of(client, "mine") == [("b",)]
    assert run_within(client, "SELECT * FROM mine.main.b") == [(2,)]


def test_unknown_name_is_refused(two: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    with pytest.raises(duckdb.Error, match="nope"):
        client.execute(f"ATTACH 'n6k://{server_url}' AS nope (TYPE n6k)")


def test_name_taken_twice_is_refused(server: Server) -> None:
    with pytest.raises(ValueError, match="already"):
        server.add("db", Database())


async def test_catalog_list(two: Server, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await ws.send(pack_frame({"t": 1, "id": 1, "op": 19}))
        assert (await recv(ws))[0] == {"t": 3, "id": 1, "catalogs": ["db", "other"]}
        assert (await recv(ws))[0] == {"t": 4, "id": 1}


async def test_plan_cannot_reach_the_other_database(server: Server, database: Database, server_url: str) -> None:
    database.table("main.items", lambda: SCAN_ITEMS)
    other = Database()
    other.table("main.items", lambda: SCAN_ITEMS)
    server.add("other", other)
    plan = copy.deepcopy(SCAN)
    read_rel(plan)["namedTable"]["names"] = ["other", "main", "items"]
    assert_refused(*await run_plan(server_url, plan))
