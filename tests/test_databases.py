"""One server, several named databases: each ATTACH reaches only the one it names."""

import asyncio

import duckdb
import pyarrow as pa
import pytest
import websockets
from helpers import assert_eventually_equals, connect, hello, recv, run_within, wait_until_open
from n6k_fusion import Postgres, PythonDatabase, Server
from n6k_protocol import pack_frame
from providers import PROVIDERS, Grants, Provider, Row

A = pa.table({"id": pa.array([1], pa.int64())})
B = pa.table({"id": pa.array([2], pa.int64())})


@pytest.fixture
def two(server: Server, database: PythonDatabase) -> Server:
    database.table("main.a", lambda: A)
    other = PythonDatabase()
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
        provided = PythonDatabase()
        provided.set_grants({})
        server.add("db", provided)


async def test_catalog_list(two: Server, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await ws.send(pack_frame({"t": 1, "id": 1, "op": 19}))
        assert (await recv(ws))[0] == {"t": 3, "id": 1, "catalogs": ["db", "other"]}
        assert (await recv(ws))[0] == {"t": 4, "id": 1}


# Which clients a database is there for


def ids(con: duckdb.DuckDBPyConnection) -> list[int]:
    return [row[0] for row in run_within(con, "SELECT id FROM d.main.items ORDER BY id")]


ROWS: list[Row] = [(1, "ann", 1.0, "x"), (2, "bob", 2.0, "y")]
GRANTED: Grants = {"main.items": {"select": True}}


def test_included_client_reads(provider: Provider, server: Server, host: str) -> None:
    provided = provider.make(ROWS)
    provided.set_grants(GRANTED)
    server.add("d", provided, include="$sub = 'hr'")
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
    provided = provider.make(ROWS)
    provided.set_grants(GRANTED)
    server.add("d", provided, include="$sub = 'hr'")
    # ``make`` drops the table that ``d`` opens.
    await server.wait_until_open()
    provided = provider.make(ROWS)
    provided.set_grants(GRANTED)
    server.add("open", provided)
    names, said = await listed(host, path)
    assert names == ["db", "open"]
    assert said[0] == said[1]


async def test_included_client_is_told(provider: Provider, server: Server, host: str) -> None:
    provided = provider.make(ROWS)
    provided.set_grants(GRANTED)
    server.add("d", provided, include="$sub = 'hr'")
    names, said = await listed(host, "hr/1/ws")
    assert names == ["d", "db"] and said[0] == "None"


# Changes while clients are connected


def empty() -> PythonDatabase:
    provided = PythonDatabase()
    provided.set_grants({})
    return provided


async def listing(ws: websockets.ClientConnection) -> list[str]:
    header, _ = await recv(ws)
    assert (header["t"], header["op"]) == (8, 20)
    return header["catalogs"]  # type: ignore[no-any-return]


async def told(server: Server, *clients: websockets.ClientConnection) -> list[list[str] | None]:
    """The list of databases each client has been sent, if it has been sent one: what comes before that of a marker."""
    server.add("marker", empty())
    server.remove("marker")
    every: list[list[str] | None] = []
    for ws in clients:
        before = []
        while "marker" not in (names := await listing(ws)):
            before.append(names)
        assert "marker" not in await listing(ws)
        assert len(before) <= 1, before
        every.append(before[0] if before else None)
    return every


async def test_clients_a_database_is_for_are_told_of_it(server: Server, host: str) -> None:
    async with websockets.connect(f"ws://{host}/hr/1/ws") as hr, websockets.connect(f"ws://{host}/ann/1/ws") as ann:
        await hello(hr)
        await hello(ann)
        server.add("open", empty())
        assert await told(server, hr, ann) == [["db", "open"], ["db", "open"]]
        server.add("staff", empty(), include="$sub = 'hr'")
        assert await told(server, hr, ann) == [["db", "open", "staff"], None]
        server.remove("staff")
        assert await told(server, hr, ann) == [["db", "open"], None]
        server.remove("open")
        assert await told(server, hr, ann) == [["db"], ["db"]]


def test_removed_database_refuses_the_next_statement(provider: Provider, server: Server, host: str) -> None:
    provided = provider.make(ROWS)
    provided.set_grants({"main.items": {"select": True, "insert": True}})
    server.add("d", provided)
    client = connect(host, "ann/1")
    client.execute("BEGIN")
    run_within(client, "INSERT INTO d.main.items VALUES (3, 'cy', 3.0, 'x')")
    server.remove("d")
    client.execute("COMMIT")
    assert [row[0] for row in provider.stored()] == [1, 2, 3]
    for sql in ("SELECT id FROM d.main.items", "INSERT INTO d.main.items VALUES (4, 'dee', 4.0, 'x')"):
        with pytest.raises(duckdb.Error, match="no database named d"):
            run_within(client, sql)
    with pytest.raises(duckdb.Error, match="no database named d"):
        connect(host, "ann/1")

    provided = provider.make(ROWS)
    provided.set_grants(GRANTED)
    server.add("d", provided)
    wait_until_open(server)
    assert ids(client) == [1, 2]


def test_database_put_back_for_others_is_gone(server: Server, host: str) -> None:
    provider = PROVIDERS["functions"]()
    provided = provider.make(ROWS)
    provided.set_grants(GRANTED)
    server.add("d", provided)
    client = connect(host, "ann/1")
    assert ids(client) == [1, 2]
    server.remove("d")
    provided = provider.make(ROWS)
    provided.set_grants(GRANTED)
    server.add("d", provided, include="$sub = 'hr'")
    with pytest.raises(duckdb.Error, match="no database named d"):
        ids(client)


def test_sync_keeps_who_a_database_is_for(server: Server, host: str, reset_postgres: None) -> None:
    upstream = PROVIDERS["postgres"]().make(ROWS)
    assert isinstance(upstream, Postgres)
    upstream.set_grants(GRANTED)
    server.add("d", upstream, include="$sub = 'hr'")
    upstream.sync()
    assert ids(connect(host, "hr/1")) == [1, 2]
    with pytest.raises(duckdb.Error, match="no database named d"):
        connect(host, "ann/1")


async def test_replacing_keeps_changes_or_clears_who_it_is_for(server: Server, host: str) -> None:
    server.add("d", empty(), include="$sub = 'hr'")
    await server.wait_until_open()
    async with websockets.connect(f"ws://{host}/hr/1/ws") as hr, websockets.connect(f"ws://{host}/ann/1/ws") as ann:
        await hello(hr)
        await hello(ann)
        await server.replace("d", empty())
        assert await told(server, hr, ann) == [None, None]
        await server.replace("d", empty(), include="$sub = 'ann'")
        assert await told(server, hr, ann) == [["db"], ["d", "db"]]
        await server.replace("d", empty())
        assert await told(server, hr, ann) == [None, None]
        await server.replace("d", empty(), include=None)
        assert await told(server, hr, ann) == [["d", "db"], None]


def test_transaction_commits_to_the_one_that_was_replaced(provider: Provider, server: Server, host: str) -> None:
    provided = provider.make(ROWS)
    provided.set_grants({"main.items": {"select": True, "insert": True}})
    server.add("d", provided)
    client = connect(host, "ann/1")
    client.execute("BEGIN")
    run_within(client, "INSERT INTO d.main.items VALUES (3, 'cy', 3.0, 'x')")
    other = PythonDatabase()
    other.table("main.items", lambda: B)
    asyncio.run(server.replace("d", other))
    client.execute("COMMIT")
    assert [row[0] for row in provider.stored()] == [1, 2, 3]
    assert ids(client) == [2]


def test_removing_what_is_not_served(server: Server) -> None:
    with pytest.raises(ValueError, match="nope"):
        server.remove("nope")


@pytest.mark.parametrize("include", ["$sub = ", "name = 'x'", "1", "'yes'"])
def test_bad_include_fails_at_add(server: Server, include: str) -> None:
    with pytest.raises(ValueError, match="include"):
        provided = PythonDatabase()
        provided.set_grants({})
        server.add("d", provided, include=include)


@pytest.mark.parametrize(
    "include, there",
    [
        ("$tenant > 3", True),
        ("$tenant = 1 OR $sub LIKE 'a%'", True),
        ("$sub", False),
        ("$sub = NULL", False),
        ("$tenant / 0 = 1", False),
    ],
)
async def test_include_conditions(server: Server, host: str, include: str, there: bool) -> None:
    provided = PythonDatabase()
    provided.set_grants({})
    server.add("d", provided, include=include)
    names, _ = await listed(host, "ann/4/ws")
    assert names == (["d", "db"] if there else ["db"])


@pytest.mark.parametrize(
    "include, told", [("$missing = 1", 'no "missing"'), ("$sub", "not a condition")], ids=["missing", "no condition"]
)
def test_include_that_fails_is_logged(
    server: Server, host: str, caplog: pytest.LogCaptureFixture, include: str, told: str
) -> None:
    provided = PythonDatabase()
    provided.set_grants({})
    server.add("d", provided, include=include)
    for _ in range(2):
        with pytest.raises(duckdb.Error, match="no database named d"):
            connect(host, "ann/1")
    assert_eventually_equals(lambda: caplog.text.count(told), 1)
