"""One server, several named databases: each ATTACH reaches only the one it names."""


import duckdb
import pyarrow as pa
import pytest
import websockets
from helpers import connect, hello, recv, run_within
from n6k_fusion import Database, Server
from n6k_protocol import pack_frame
from providers import Grants, Provider, Row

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


# Which clients a database is there for


def ids(con: duckdb.DuckDBPyConnection) -> list[int]:
    return [row[0] for row in run_within(con, "SELECT id FROM d.main.items ORDER BY id")]  # type: ignore[misc]


ROWS: list[Row] = [(1, "ann", 1.0, "x"), (2, "bob", 2.0, "y")]
GRANTED: Grants = {"main.items": {"select": True}}


def test_included_client_reads(provider: Provider, server: Server, host: str) -> None:
    server.add("d", provider.make(ROWS, GRANTED, include="$sub = 'hr'"))
    assert ids(connect(host, "hr/1")) == [1, 2]


async def listed(host: str, path: str) -> tuple[list[str], list[str]]:
    """The databases a client is told of, and what opening `d` and one that is not there says."""
    async with websockets.connect(f"ws://{host}/{path}") as ws:
        await hello(ws)
        await ws.send(pack_frame({"t": 1, "id": 1, "op": 19}))
        names = (await recv(ws))[0]["catalogs"]
        assert (await recv(ws))[0]["t"] == 4
        said = []
        for ns, name in enumerate(("d", "nope"), start=1):
            await ws.send(pack_frame({"t": 15, "ns": ns, "catalog": name, "capabilities": []}))
            header = (await recv(ws))[0]
            said.append(str(header.get("exception_message")).replace(f"named {name}", "named …"))
        return names, said


@pytest.mark.parametrize("path", ["ann/1/ws", "anon/ws"], ids=["does not match", "not in the context"])
async def test_excluded_client_is_told_nothing(provider: Provider, server: Server, host: str, path: str) -> None:
    server.add("d", provider.make(ROWS, GRANTED, include="$sub = 'hr'"))
    server.add("open", provider.make(ROWS, GRANTED))
    names, said = await listed(host, path)
    assert names == ["open"]
    assert said[0] == said[1]


async def test_included_client_is_told(provider: Provider, server: Server, host: str) -> None:
    server.add("d", provider.make(ROWS, GRANTED, include="$sub = 'hr'"))
    names, said = await listed(host, "hr/1/ws")
    assert names == ["d"] and said[0] == "None"
