"""What is served of a provider, and how that changes while clients are connected."""

import asyncio
import weakref
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
from typing import Any

import duckdb
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from conftest import Web
from helpers import EVERYTHING, PG, assert_eventually_equals, connect, hello_frame, run_within, wait_until_open, warned
from n6k_fusion import CustomProvider, Files, N6kRemote, Postgres, PythonDatabase, Server
from n6k_fusion._client import Authenticate
from n6k_fusion.custom import Filter
from providers import Provider, Row
from starlette.websockets import WebSocket

ROWS: list[Row] = [(1, "ann", 1.0, "x"), (2, "bob", 2.0, "y")]
IDS = pa.schema([("id", pa.int64())])
READ: dict[str, dict[str, Any]] = {"*": {"select": True}}


def ids(client: duckdb.DuckDBPyConnection, table: str = "d.main.items") -> list[object]:
    return [row[0] for row in run_within(client, f"SELECT id FROM {table} ORDER BY id")]


def tables(client: duckdb.DuckDBPyConnection) -> list[object]:
    sql = "SELECT table_name FROM duckdb_tables() WHERE database_name = 'd' ORDER BY 1"
    return [row[0] for row in run_within(client, sql)]


@pytest.fixture
def hosts(web: Web) -> Iterator[Callable[[Server], str]]:
    numbers: list[int] = []

    def serve(server: Server) -> str:
        numbers.append(next(web.numbers))
        web.servers[numbers[-1]] = server
        return f"127.0.0.1:{web.port}/{numbers[-1]}"

    yield serve
    for number in numbers:
        del web.servers[number]


# Grants


def test_grants_are_required() -> None:
    for make in (
        lambda: Files({}),  # type: ignore[call-arg]
        lambda: Postgres(**PG),  # type: ignore[call-arg]
        CustomProvider,
        lambda: N6kRemote("n6k://h").provider("d"),  # type: ignore[call-arg]
    ):
        with pytest.raises(TypeError, match="grants"):
            make()  # type: ignore[call-arg]


def test_server_without_grants_gives_what_the_provider_does(provider: Provider, server: Server, host: str) -> None:
    made = provider.make(ROWS)
    server.add("d", made)
    client = connect(host, "ann/1")
    assert tables(client) == ["hidden", "items"]
    made.set_grants({"main.items": {"select": "name = $sub"}})
    assert_eventually_equals(lambda: tables(client), ["items"])
    assert ids(client) == [1]
    for bad in ({"main.items": {"select": "nope = 1"}}, {"main.nope": {"select": True}}, {"*": {"drop": True}}):
        with pytest.raises(ValueError, match="nope|drop"):
            made.set_grants(bad)
        assert ids(client) == [1]
    made.set_grants({})
    assert_eventually_equals(lambda: tables(client), [])


def test_both_grants_hold(provider: Provider, server: Server, host: str, caplog: pytest.LogCaptureFixture) -> None:
    made = provider.make([*ROWS, (3, "ann", 3.0, "z")])
    made.set_grants({"main.items": {"select": "name = $sub"}})
    server.add("d", made, grants={"*": {"select": "id > 1"}})
    client = connect(host, "ann/1")
    assert (tables(client), ids(client)) == (["items"], [3])
    server.set_grants("d", {"main.items": {"select": "id = 1"}})
    assert ids(client) == [1]
    with pytest.raises(ValueError, match="main.hidden"):
        server.set_grants("d", {"main.hidden": {"select": True}})
    made.set_grants({"main.hidden": {"select": True}})
    assert "main.items" in caplog.text
    assert tables(client) == ["items"]
    with pytest.raises(duckdb.Error, match='"d.main.items" cannot be served'):
        ids(client)


def test_misfit_of_the_provider_fails_at_opening(provider: Provider, server: Server) -> None:
    made = provider.make(ROWS)
    made.set_grants({"main.items": {"select": "nope = 1"}})
    with pytest.raises(ValueError, match="d: main.items.*nope"):
        server.add("d", made)
        wait_until_open(server)


def test_grants_of_a_function(server: Server, host: str) -> None:
    functions = PythonDatabase()
    saved: list[pa.Table] = []
    served = pa.table({"id": [1, 2]}, schema=IDS)
    functions.table("main.open", lambda: served, on_insert=saved.append)
    functions.table("main.own", lambda: served, on_insert=saved.append, grants={"select": "id = $tenant"})
    functions.table("main.shut", lambda: served, grants={})

    @functions.rpc("main.call", returns=IDS)
    def call() -> pa.Table:
        return served

    functions.rpc("main.uncalled", call, returns=IDS, grants={"call": False})
    server.add("d", functions)
    client = connect(host, "ann/2")
    assert tables(client) == ["open", "own"]
    assert (ids(client, "d.main.open"), ids(client, "d.main.own")) == ([1, 2], [2])
    assert run_within(client, "INSERT INTO d.main.open VALUES (3)") == [(1,)]
    with pytest.raises(duckdb.Error):
        run_within(client, "INSERT INTO d.main.own VALUES (3)")
    assert len(run_within(client, "SELECT * FROM d.call()")) == 2
    with pytest.raises(duckdb.Error, match="uncalled"):
        run_within(client, "SELECT * FROM d.uncalled()")

    @functions.table("main.later", grants={"select": "id > 1"})
    def later() -> pa.Table:
        return served

    assert_eventually_equals(lambda: tables(client), ["later", "open", "own"])
    assert ids(client, "d.main.later") == [2]


@pytest.mark.parametrize("is_served", [False, True])
def test_bad_grant_of_a_function_adds_nothing(server: Server, host: str, is_served: bool) -> None:
    functions = PythonDatabase()
    if is_served:
        server.add("d", functions)
    served = pa.table({"id": [1]}, schema=IDS)
    for bad in ({"select": "nope = 1"}, {"insert": True}, {"call": True}, {"drop": True}, {"select": 3}):
        with pytest.raises(ValueError, match="main.items"):
            functions.table("main.items", lambda: served, returns=IDS, grants=bad)  # type: ignore[arg-type]
    for bad in ({"select": True}, {"call": "1 = 1"}):
        with pytest.raises(ValueError, match="main.items"):
            functions.rpc("main.items", lambda: served, returns=IDS, grants=bad)
    functions.table("main.items", lambda: served)
    if not is_served:
        server.add("d", functions)
    assert tables(connect(host, "ann/1")) == ["items"]


def test_grants_of_a_file(tmp_path: Path, server: Server, host: str) -> None:
    a, b = write(tmp_path / "a.parquet", id=[1, 2]), write(tmp_path / "b.parquet", name=["x"])
    files = Files({"main.items": a}, grants={"main.items": {"select": True}})
    server.add("d", files)
    client = connect(host, "ann/1")
    files.add_table("main.shut", a)
    files.add_table("main.own", a, grants={"select": "id > 1"})
    assert_eventually_equals(lambda: tables(client), ["items", "own"])
    assert ids(client, "d.main.own") == [2]
    with pytest.raises(ValueError, match="main.bad"):
        files.add_table("main.bad", b, grants={"select": "id > 1"})
    files.add_table("main.bad", b, grants={"select": True})
    assert_eventually_equals(lambda: tables(client), ["bad", "items", "own"])


def test_no_grants_show_nothing(provider: Provider, server: Server, host: str) -> None:
    server.add("d", provider.make(ROWS), grants={})
    client = connect(host, "ann/1")
    assert tables(client) == []
    with pytest.raises(duckdb.Error):
        ids(client)


def test_entry_of_its_own_replaces_everything(provider: Provider, server: Server, host: str) -> None:
    server.add("d", provider.make(ROWS), grants={**READ, "main.hidden": {"select": False}})
    client = connect(host, "ann/1")
    assert (tables(client), ids(client)) == (["items"], [1, 2])


def test_verbs_without_a_table_are_refused(server: Server) -> None:
    with pytest.raises(ValueError, match="schema.name"):
        server.add("d", PythonDatabase(), grants={"select": True})  # type: ignore[dict-item]


def test_rpc_needs_a_grant(server: Server, host: str) -> None:
    functions = PythonDatabase()
    for name in ("main.open", "main.closed"):
        functions.rpc(name, lambda: pa.table({"id": [1]}, schema=IDS), returns=IDS)
    with pytest.raises(ValueError, match="main.open.*call"):
        server.add("d", functions, grants={"main.open": {"call": "1 = 1"}})
        wait_until_open(server)
    server.remove("d")
    server.add("d", functions, grants={"main.open": {"call": True}})
    client = connect(host, "ann/1")
    assert run_within(client, "SELECT * FROM d.open()") == [(1,)]
    with pytest.raises(duckdb.Error, match="closed"):
        run_within(client, "SELECT * FROM d.closed()")


def test_set_grants(provider: Provider, server: Server, host: str) -> None:
    server.add("d", provider.make(ROWS), grants=READ)
    client = connect(host, "ann/1")
    assert ids(client) == [1, 2]
    server.set_grants("d", {"main.items": {"select": "name = $sub"}})
    assert ids(client) == [1]
    for bad in ({"main.items": {"select": "nope = 1"}}, {"main.nope": {"select": True}}, {"*": {"drop": True}}):
        with pytest.raises(ValueError, match="nope|drop"):
            server.set_grants("d", bad)
        assert ids(client) == [1]
    server.set_grants("d", {})
    assert_eventually_equals(lambda: tables(client), [])
    with pytest.raises(ValueError, match="nope"):
        server.set_grants("nope", {})


def test_one_provider_on_two_servers(provider: Provider, hosts: Callable[[Server], str]) -> None:
    made = provider.make(ROWS)
    one, two = Server(), Server()
    one.add("d", made, grants={"main.items": {"select": "id = 1"}})
    two.add("d", made, grants={"main.items": {"select": "id = 2"}})
    two.add("again", made, grants=READ)
    clients = [connect(hosts(server), "ann/1") for server in (one, two)]
    assert [ids(client) for client in clients] == [[1], [2]]
    one.remove("d")
    assert ids(clients[1]) == [2]


# Changes


def test_functions_added_while_served(server: Server, host: str) -> None:
    functions = PythonDatabase()
    functions.table("main.items", lambda: pa.table({"id": [1]}, schema=IDS))
    server.add("d", functions, grants={"*": {"select": "id > 1", "call": True}})
    client = connect(host, "ann/1")
    assert tables(client) == ["items"]
    functions.table("main.more", lambda: pa.table({"id": [1, 2]}, schema=IDS))
    assert_eventually_equals(lambda: tables(client), ["items", "more"])
    assert ids(client, "d.main.more") == [2]
    other = pa.table({"name": ["a"]})
    with pytest.raises(ValueError, match="main.misfit"):
        functions.table("main.misfit", lambda: other)
    assert tables(client) == ["items", "more"]
    server.set_grants("d", {"*": {"select": True, "call": True}})
    functions.table("main.misfit", lambda: other)
    assert_eventually_equals(lambda: tables(client), ["items", "misfit", "more"])
    functions.rpc("main.later", lambda: pa.table({"id": [7]}, schema=IDS), returns=IDS)
    called = "SELECT function_name FROM duckdb_functions() WHERE database_name = 'd'"
    assert_eventually_equals(lambda: run_within(client, called), [("later",)])
    assert run_within(client, "SELECT * FROM d.later()") == [(7,)]


def write(path: Path, **columns: Any) -> Path:
    pq.write_table(pa.table(columns), path)
    return path


def test_file_table_added_while_served(tmp_path: Path, server: Server, host: str) -> None:
    files = Files({"main.items": write(tmp_path / "a.parquet", id=[1])}, grants=EVERYTHING)
    server.add("d", files, grants={"main.items": {"select": True}})
    client = connect(host, "ann/1")
    assert tables(client) == ["items"]
    files.add_table("main.more", write(tmp_path / "b.parquet", id=[2]))
    assert tables(client) == ["items"]
    server.set_grants("d", {"*": {"select": "id > 0"}})
    assert_eventually_equals(lambda: tables(client), ["items", "more"])
    files.add_table("main.third", write(tmp_path / "c.parquet", id=[3]))
    assert_eventually_equals(lambda: tables(client), ["items", "more", "third"])
    assert ids(client, "d.main.third") == [3]
    misfit = write(tmp_path / "d.parquet", name=["a"])
    for name, path, why in [
        ("main.misfit", misfit, "main.misfit"),
        ("main.more", misfit, "already"),
        ("main.none", tmp_path / "none.parquet", "no files"),
    ]:
        with pytest.raises(ValueError, match=why):
            files.add_table(name, path)
    files.sync()
    assert tables(client) == ["items", "more", "third"]


def test_misfit_on_one_server_adds_to_none(tmp_path: Path, hosts: Callable[[Server], str]) -> None:
    files = Files({"main.items": write(tmp_path / "a.parquet", id=[1])}, grants=EVERYTHING)
    one, two = Server(), Server()
    one.add("d", files, grants=READ)
    two.add("d", files, grants={"*": {"select": "id > 0"}})
    client = connect(hosts(one), "ann/1")
    misfit = write(tmp_path / "b.parquet", name=["a"])
    with pytest.raises(ValueError, match="main.more"):
        files.add_table("main.more", misfit)
    assert tables(client) == ["items"]
    two.remove("d")
    files.add_table("main.more", misfit)
    assert_eventually_equals(lambda: tables(client), ["items", "more"])


def test_files_sync(tmp_path: Path, server: Server, host: str, caplog: pytest.LogCaptureFixture) -> None:
    items, more = tmp_path / "a.parquet", tmp_path / "b.parquet"
    files = Files({"main.items": write(items, id=[1], tenant=[1]), "main.more": write(more, id=[2])}, grants=EVERYTHING)
    server.add("d", files, grants={"main.items": {"select": "tenant = $tenant"}, "main.more": {"select": True}})
    client = connect(host, "ann/1")
    assert run_within(client, "SELECT * FROM d.main.items") == [(1, 1)]

    write(items, name=["a"], tenant=[1])
    files.sync()
    assert_eventually_equals(lambda: [c[0] for c in run_within(client, "DESCRIBE d.main.items")], ["name", "tenant"])
    assert run_within(client, "SELECT * FROM d.main.items") == [("a", 1)]
    assert not warned(caplog)

    more.unlink()
    files.sync()
    assert "main.more cannot be served" in caplog.text and "no files" in caplog.text
    with pytest.raises(duckdb.Error, match='"d.main.more" cannot be served: its files cannot be read'):
        run_within(client, "SELECT * FROM d.main.more")

    write(more, id=[3])
    write(items, id=[1])
    files.sync()
    assert "main.items" in caplog.text
    assert_eventually_equals(lambda: run_within(client, "SELECT * FROM d.main.more"), [(3,)])
    with pytest.raises(duckdb.Error, match='"d.main.items" cannot be served'):
        ids(client)
    files.add_table("main.third", more)

    caplog.clear()
    write(items, id=[1], tenant=[1])
    files.sync()
    assert not warned(caplog)
    assert_eventually_equals(lambda: tables(client), ["items", "more"])


def test_custom_sync(server: Server, host: str, caplog: pytest.LogCaptureFixture) -> None:
    class Changing(CustomProvider):
        names = ("main.items",)

        def tables(self) -> dict[str, pa.Schema]:
            return dict.fromkeys(self.names, IDS)

        async def scan(self, table: str, columns: list[str], filters: list[Filter]) -> pa.Table:
            return pa.table({"id": [len(table)]}, schema=IDS).select(columns)

    changing = Changing(grants=EVERYTHING)
    server.add("d", changing, grants={**READ, "main.items": {"select": True}})
    client = connect(host, "ann/1")
    assert tables(client) == ["items"]
    changing.names = ("main.b",)
    changing.sync()
    assert "main.items" in caplog.text
    assert_eventually_equals(lambda: tables(client), ["b", "items"])
    with pytest.raises(
        duckdb.Error, match='"d.main.items" cannot be served: it no longer exists in its source database'
    ):
        ids(client)
    assert ids(client, "d.main.b") == [6]


def test_sync_before_it_is_served(tmp_path: Path) -> None:
    files = Files({"main.items": tmp_path / "none.parquet"}, grants=EVERYTHING)
    files.sync()
    files.add_table("main.more", tmp_path / "none.parquet")


@pytest.mark.parametrize("kind", [Files, Postgres, CustomProvider])
def test_only_functions_take_functions(kind: type) -> None:
    assert not hasattr(kind, "table") and not hasattr(kind, "rpc")


# All of Postgres


def test_all_tables_are_opened_in_as_many_statements_as_one(
    admin: psycopg.Connection, server: Server, host: str, postgres_log: Callable[[], list[str]]
) -> None:
    def opened(**options: Any) -> int:
        before = len(postgres_log())
        server.add("d", Postgres(**PG, sslmode="disable", grants=READ, **options))
        wait_until_open(server)
        return len(postgres_log()) - before

    admin.execute("DROP SCHEMA IF EXISTS n6k_many CASCADE; CREATE SCHEMA n6k_many")
    try:
        one = opened(tables=["public.users"])
        server.remove("d")
        for n in range(50):
            admin.execute(f"CREATE TABLE n6k_many.t{n} (id bigint)".encode())
        assert opened() == one >= 3
        client = connect(host, "ann/1")
        assert {f"t{n}" for n in range(50)} < set(tables(client))
        assert ids(client, "d.n6k_many.t7") == []
    finally:
        admin.execute("DROP SCHEMA n6k_many CASCADE")


def test_everything_is_granted_to_everyone(provider: Provider, server: Server, host: str) -> None:
    server.add("d", provider.make(ROWS), grants=EVERYTHING)
    assert tables(connect(host, "ann/1")) == ["hidden", "items"]


async def never(token: str) -> dict[str, object]:
    await asyncio.Event().wait()
    return {}


@pytest.mark.parametrize("authenticate", [None, never], ids=["connected", "authenticating"])
async def test_server_is_released_when_its_client_leaves(authenticate: Authenticate | None) -> None:
    messages: list[dict[str, Any]] = [
        {"type": "websocket.connect"},
        {"type": "websocket.receive", "bytes": hello_frame()},
        {"type": "websocket.disconnect", "code": 1000},
    ]

    async def receive() -> dict[str, Any]:
        return messages.pop(0)

    async def send(message: object) -> None:
        pass

    server = Server()
    released = weakref.ref(server)
    await server.handle(WebSocket({"type": "websocket"}, receive, send), authenticate=authenticate)
    del server
    assert released() is None


async def serve_until_a_send_raises(error: Exception) -> None:
    messages: list[dict[str, Any]] = [
        {"type": "websocket.connect"},
        {"type": "websocket.receive", "bytes": hello_frame()},
    ]
    greeted = asyncio.Event()

    async def receive() -> dict[str, Any]:
        if not messages:
            await asyncio.Event().wait()
        return messages.pop(0)

    async def send(message: Mapping[str, Any]) -> None:
        if greeted.is_set():
            raise error
        if message["type"] == "websocket.send":
            greeted.set()

    server = Server()
    handling = asyncio.create_task(server.handle(WebSocket({"type": "websocket"}, receive, send)))
    await greeted.wait()
    server.add("db", PythonDatabase(), grants=READ)
    await asyncio.wait_for(handling, 5)


async def test_crash_while_sending_ends_the_client() -> None:
    with pytest.RaisesGroup(pytest.RaisesExc(RuntimeError, match="broken")):
        await serve_until_a_send_raises(RuntimeError("broken"))


async def test_client_that_leaves_while_it_is_sent_to_is_no_error() -> None:
    await serve_until_a_send_raises(OSError("gone"))
