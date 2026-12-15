"""What every kind of provider must do alike. A new one needs only an adapter in `providers.py`."""

from collections.abc import AsyncIterator, Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from typing import Any

import duckdb
import pytest
import websockets
from n6k_protocol import pack_frame

from n6k_fusion import Server

import plans
from providers import SECRET, Grants, Provider, Row, pg_tables, provider  # noqa: F401  (the last two are fixtures)
from test_attach import run_within
from test_context import connect, host  # noqa: F401  (host is a fixture)
from test_federation import AWKWARD
from test_security import REFUSED, run_plan
from test_shared_transactions import Client
from test_wire import hello, recv
from test_write_catalog import insert, run, write_plan

ROWS: list[Row] = [(1, "ann", 1.0, "x"), (2, "bob", 2.0, "y"), (3, "cy", 3.0, "x"), (4, "dee", 10.0, "y")]
VERBS = ["select", "insert", "update", "delete"]
ALL: dict[str, bool | str] = dict.fromkeys(VERBS, True)
Serve = Callable[..., None]


@pytest.fixture
def serve(provider: Provider, server: Server) -> Serve:
    """Serves the provider as ``d``, `main.items` under the grants given."""

    def serve(rows: list[Row] = ROWS, **grants: bool | str) -> None:
        server.add("d", provider.make(rows, {"main.items": grants or ALL}))

    return serve


@pytest.fixture
def attach(serve: Serve, server_url: str, client: duckdb.DuckDBPyConnection) -> Callable[..., duckdb.DuckDBPyConnection]:
    def attach(rows: list[Row] = ROWS, **grants: bool | str) -> duckdb.DuckDBPyConnection:
        serve(rows, **grants)
        client.execute(f"ATTACH 'n6k://{server_url}' AS d (TYPE n6k)")
        return client

    return attach


Attach = Callable[..., duckdb.DuckDBPyConnection]


@asynccontextmanager
async def speaking(server_url: str) -> AsyncIterator[Client]:
    """A client that sends what the n6k client would not, with ``d`` open on ns 1."""
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await ws.send(pack_frame({"t": 15, "ns": 1, "catalog": "d", "capabilities": []}))
        assert (await recv(ws))[0]["t"] == 16
        yield Client(ws)


async def write(server_url: str, plan: str | None) -> str | None:
    """The error `plan`, or a captured INSERT, and its COMMIT earn."""
    async with speaking(server_url) as client:
        link = await client.link(1, None)
        error = await (insert(client, link, "") if plan is None else run(client, link, plan))
        return error or await client.end(link, "COMMIT")


# Reads and writes


def test_reads(attach: Attach) -> None:
    client = attach()
    assert run_within(client, "SELECT * FROM d.main.items ORDER BY id") == ROWS
    assert run_within(client, "SELECT name FROM d.main.items WHERE price > 2 AND cat = 'x'") == [("cy",)]
    assert run_within(client, "SELECT cat, count(*), sum(price) FROM d.main.items GROUP BY cat ORDER BY cat") == [
        ("x", 2, 4.0),
        ("y", 2, 12.0),
    ]


def test_writes(attach: Attach, provider: Provider) -> None:
    client = attach()
    assert run_within(client, "INSERT INTO d.main.items VALUES (5, 'eve', 5.0, 'x'), (6, NULL, NULL, NULL)") == [(2,)]
    assert run_within(client, "UPDATE d.main.items SET price = price + 1, name = 'q' WHERE cat = 'y'") == [(2,)]
    assert run_within(client, "DELETE FROM d.main.items WHERE id IN (1, 3)") == [(2,)]
    assert provider.stored() == [(2, "q", 3.0, "y"), (4, "q", 11.0, "y"), (5, "eve", 5.0, "x"), (6, None, None, None)]


@pytest.mark.parametrize("sql", ["UPDATE d.main.items SET price = 0 WHERE id = 99", "DELETE FROM d.main.items WHERE id = 99"])
def test_change_of_no_rows(attach: Attach, provider: Provider, sql: str) -> None:
    assert run_within(attach(), sql) == [(0,)]
    assert provider.stored() == ROWS


def test_awkward_strings(attach: Attach, provider: Provider) -> None:
    client = attach([(i, value, 1.0, "x") for i, value in enumerate(AWKWARD)], **{**ALL, "update": "cat = 'x'"})
    for i, value in enumerate(AWKWARD):
        literal = "'" + value.replace("'", "''") + "'"
        assert run_within(client, f"SELECT id FROM d.main.items WHERE name = {literal}") == [(i,)]
        assert run_within(client, f"UPDATE d.main.items SET name = '!' WHERE name = {literal}") == [(1,)]
        assert run_within(client, f"UPDATE d.main.items SET name = {literal} WHERE name = '!'") == [(1,)]
        client.execute("INSERT INTO d.main.items VALUES (?, ?, 1, 'x')", [100 + i, value])
        client.execute("INSERT INTO d.main.items VALUES (?, ?, 1, 'x')", [200 + i, value])
        assert run_within(client, f"DELETE FROM d.main.items WHERE id >= 200 AND name = {literal}") == [(1,)]
    expected = [(i, value, 1.0, "x") for i, value in enumerate(AWKWARD)]
    assert provider.stored() == expected + [(100 + i, *row) for i, *row in expected]


# Transactions

CHANGES = [
    "INSERT INTO d.main.items VALUES (5, 'eve', 5.0, 'x')",
    "UPDATE d.main.items SET price = 0 WHERE id = 1",
    "DELETE FROM d.main.items WHERE id = 1",
]


@pytest.mark.parametrize("change", CHANGES, ids=["insert", "update", "delete"])
@pytest.mark.parametrize("end", ["COMMIT", "ROLLBACK", "disconnect"])
def test_saved_only_by_commit(attach: Attach, provider: Provider, change: str, end: str) -> None:
    client = attach()
    client.execute("BEGIN")
    assert run_within(client, change) == [(1,)]
    assert provider.stored() == ROWS
    if end == "disconnect":
        client.close()
    else:
        run_within(client, end)
    assert (provider.stored() == ROWS) == (end != "COMMIT")


# Grants


def test_select_filter_hides_rows(attach: Attach) -> None:
    client = attach(select="cat = 'x'")
    assert run_within(client, "SELECT id FROM d.main.items ORDER BY id") == [(1,), (3,)]
    assert run_within(client, "SELECT count(*), sum(price) FROM d.main.items") == [(2, 4.0)]
    assert run_within(client, "SELECT count(*) FROM d.main.items") == [(2,)]
    assert run_within(client, "SELECT id FROM d.main.items WHERE cat = 'y'") == []
    assert run_within(client, "SELECT id FROM d.main.items ORDER BY price DESC LIMIT 1") == [(3,)]


def test_changes_reach_only_granted_rows(attach: Attach, provider: Provider) -> None:
    client = attach(select="id < 4", update="cat = 'x'", delete="cat = 'y'")
    assert run_within(client, "UPDATE d.main.items SET price = 0") == [(2,)]
    assert run_within(client, "DELETE FROM d.main.items") == [(1,)]
    assert provider.stored() == [(1, "ann", 0.0, "x"), (3, "cy", 0.0, "x"), (4, "dee", 10.0, "y")]


@pytest.mark.parametrize(
    "values",
    ["(5, 'e', 1, 'y')", "(5, 'e', 1, NULL)", "(5, 'e', 1, 'x'), (6, 'f', 1, 'y'), (7, 'g', 1, 'x')"],
    ids=["breaks it", "null", "one of three"],
)
def test_insert_policy(attach: Attach, provider: Provider, values: str) -> None:
    client = attach(select=True, insert="cat = 'x'")
    with pytest.raises(duckdb.Error, match="insert policy"):
        run_within(client, f"INSERT INTO d.main.items VALUES {values}")
    assert provider.stored() == ROWS
    assert run_within(client, "INSERT INTO d.main.items VALUES (5, 'ok', 1, 'x')") == [(1,)]


@pytest.mark.parametrize("new", ["'y'", "NULL"])
def test_update_policy_checks_the_new_row(attach: Attach, provider: Provider, new: str) -> None:
    client = attach(select=True, update="cat = 'x'")
    with pytest.raises(duckdb.Error, match="update policy"):
        run_within(client, f"UPDATE d.main.items SET cat = {new} WHERE id = 1")
    assert provider.stored() == ROWS


def test_granted_verbs_are_listed(attach: Attach) -> None:
    client = attach(select=True, update="cat = 'x'")
    verbs = run_within(client, "SELECT verbs FROM n6k_table_permissions('d') WHERE name = 'items'")
    assert verbs == [(["select", "update"],)]


@pytest.mark.parametrize("verb", ["insert", "update", "delete"])
async def test_ungranted_verb_is_refused(serve: Serve, provider: Provider, server_url: str, verb: str) -> None:
    serve(**{**ALL, verb: False})
    error = await write(server_url, None if verb == "insert" else write_plan(verb, ""))
    assert error and "does not take" in error
    assert provider.stored() == ROWS


async def test_ungranted_table_is_unreachable(serve: Serve, server_url: str) -> None:
    serve()
    async with speaking(server_url) as client:
        await client.ws.send(pack_frame({"t": 1, "id": 1, "op": 2, "ns": 1, "table_functions": True}))
        listed = (await recv(client.ws))[0]
        assert [table["name"] for table in listed["tables"]] == ["items"]
        assert (await recv(client.ws))[0]["t"] == 4
        said = []
        for name in ("hidden", "nope"):
            await client.ws.send(pack_frame({"t": 1, "id": 2, "op": 3, "ns": 1, "schema": "main", "table": name}))
            header = (await recv(client.ws))[0]
            assert header["t"] == 5
            said.append(header["exception_message"].replace(name, "…"))
        assert said[0] == said[1]
    end, seen = await run_plan(server_url, plans.query(plans.items("d", "hidden"), 4), catalog="d")
    assert REFUSED in end["exception_message"] and SECRET.encode() not in seen
    for verb in ("insert", "update", "delete"):
        assert await write_to_hidden(server_url, verb)


async def write_to_hidden(server_url: str, verb: str) -> str | None:
    if verb != "insert":
        return await write(server_url, plans.change(verb, captured_functions(), table="hidden"))
    async with speaking(server_url) as client:
        return await client.insert_user(await client.link(1, None), table="hidden")


def captured_functions() -> plans.Functions:
    """Those the captured UPDATE and DELETE call, as they number them."""
    functions = plans.Functions()
    functions.names = ["equal", "add"]
    return functions


# Context


def ids(con: duckdb.DuckDBPyConnection) -> list[int]:
    return [row[0] for row in run_within(con, "SELECT id FROM d.main.items ORDER BY id")]  # type: ignore[misc]


HOSTILE = "x' OR '1'='1"


def test_each_connection_reaches_its_own_rows(serve: Serve, provider: Provider, host: str) -> None:
    rows = [(1, "ann", 1.0, "x"), (2, "bob", 1.0, "x"), (3, HOSTILE, 1.0, "x")]
    serve(rows, **dict.fromkeys(VERBS, "name = $sub"))
    assert ids(connect(host, "ann/1")) == [1]
    assert ids(connect(host, f"{HOSTILE}/1")) == [3]
    bob = connect(host, "bob/1")
    with pytest.raises(duckdb.Error, match="insert policy"):
        run_within(bob, "INSERT INTO d.main.items VALUES (9, 'ann', 1, 'x')")
    assert run_within(bob, "INSERT INTO d.main.items VALUES (9, 'bob', 1, 'x')") == [(1,)]
    assert run_within(bob, "DELETE FROM d.main.items WHERE id = 9") == [(1,)]
    assert run_within(bob, "UPDATE d.main.items SET price = 7") == [(1,)]
    assert run_within(bob, "DELETE FROM d.main.items WHERE id = 1") == [(0,)]
    assert provider.stored() == [(1, "ann", 1.0, "x"), (2, "bob", 7.0, "x"), (3, HOSTILE, 1.0, "x")]


def test_missing_context_refuses_the_attach(serve: Serve, host: str) -> None:
    serve(select="name = $sub")
    with pytest.raises(duckdb.Error, match="sub"):
        connect(host, "anon")


def test_connections_at_the_same_time_stay_apart(serve: Serve, host: str) -> None:
    people = [f"p{i}" for i in range(4)]
    serve([(i, name, 1.0, "x") for i, name in enumerate(people)], select="name = $sub")
    connections = [connect(host, f"{name}/1") for name in people]

    def read(i: int) -> set[tuple[int, ...]]:
        return {tuple(ids(connections[i])) for _ in range(25)}

    with ThreadPoolExecutor(len(people)) as pool:
        assert list(pool.map(read, range(len(people)))) == [{(i,)} for i in range(len(people))]


# Hidden rows

# Postgres runs what it reckons cheapest first: the last costs more than the client's cast.
VISIBLE = ["cat = 'y'", "lower(upper(lower(cat))) = 'y'"]
NUMBERED: list[Row] = [(1, "HIDDEN", 1.0, "x"), (2, "5", 2.0, "y"), (3, "7", 3.0, "y")]


@pytest.mark.parametrize("visible", VISIBLE)
@pytest.mark.parametrize("how", ["read", "update", "delete"])
async def test_errors_do_not_tell_of_hidden_rows(
    serve: Serve, provider: Provider, server_url: str, how: str, visible: str
) -> None:
    serve(NUMBERED, select=visible, update=True, delete=True)
    functions = captured_functions()
    is_five = functions.call("equal", "bool", plans.cast(plans.field(1), "i64"), plans.literal("i64", 5))
    if how == "read":
        plan = plans.query(plans.where(plans.items("d"), is_five), 4, functions)
        end, seen = await run_plan(server_url, plan, catalog="d")
        assert "exception_message" not in end, end
        assert b"HIDDEN" not in seen
    else:
        assert await write(server_url, plans.change(how, functions, condition=is_five)) is None
        changed: list[Row] = [(2, "5", 3.0, "y")] if how == "update" else []
        assert provider.stored() == [NUMBERED[0], *changed, NUMBERED[2]]


def test_function_only_the_client_has_sees_no_hidden_row(attach: Attach) -> None:
    client = attach([(1, "HIDDEN", 1.0, "x"), (2, "2024", 2.0, "y")], select="cat = 'y'")
    assert run_within(client, "SELECT reverse(name) FROM d.main.items") == [("4202",)]
    # strptime fails on HIDDEN.
    assert run_within(client, "SELECT id FROM d.main.items WHERE year(strptime(name, '%Y')) = 2024") == [(2,)]


# Functions the server does not say it has

UNDECLARED: dict[str, Callable[[plans.Functions], plans.Json]] = {
    "sqrt": lambda f: f.call("sqrt", "fp64", plans.field(2)),
    "repeat": lambda f: f.call("character_length", "i64", f.call("repeat", "string", plans.field(1), plans.literal("i64", 3))),
}


@pytest.mark.parametrize("name", UNDECLARED)
@pytest.mark.parametrize("place", ["read", "update condition", "update value", "delete condition"])
async def test_undeclared_function_is_refused(
    serve: Serve, provider: Provider, server_url: str, name: str, place: str
) -> None:
    serve()
    functions = captured_functions()
    called = plans.cast(UNDECLARED[name](functions), "fp64")
    condition = functions.call("equal", "bool", called, plans.literal("fp64", 1.0))
    if place == "read":
        plan = plans.query(plans.select(plans.items("d"), 4, called), 1, functions)
        error = (await run_plan(server_url, plan, catalog="d"))[0].get("exception_message")
    else:
        detail: dict[str, Any] = {"values": [called]} if place == "update value" else {"condition": condition}
        error = await write(server_url, plans.change(place.split()[0], functions, **detail))
    assert error and REFUSED in error and name in error, error
    assert provider.stored() == ROWS


async def test_undeclared_types_of_a_declared_function_are_refused(serve: Serve, server_url: str) -> None:
    """`sum` is declared over DOUBLE, not BIGINT, which would wrap where DuckDB's does not."""
    serve()
    functions = plans.Functions()
    total = plans.aggregate(plans.items("d"), functions.anchor("sum"), "i64", plans.field(0))
    end, _ = await run_plan(server_url, plans.query(total, 1, functions), catalog="d")
    assert REFUSED in end.get("exception_message", ""), end


# Which clients a provider is there for

GRANTED: Grants = {"main.items": {"select": True}}


def test_included_client_reads(provider: Provider, server: Server, host: str) -> None:
    server.add("d", provider.make(ROWS, GRANTED, include="$sub = 'hr'"))
    assert ids(connect(host, "hr/1")) == [1, 2, 3, 4]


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
