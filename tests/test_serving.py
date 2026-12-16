"""What is served of a provider, and how that changes while clients are connected."""

import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import duckdb
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from conftest import Web
from helpers import EVERYTHING, PG, connect, run_within
from n6k_fusion import CustomProvider, Files, Functions, Postgres, Server
from n6k_fusion.custom import Filter
from providers import Provider, Row

ROWS: list[Row] = [(1, "ann", 1.0, "x"), (2, "bob", 2.0, "y")]
IDS = pa.schema([("id", pa.int64())])
READ: dict[str, dict[str, Any]] = {"*": {"select": True}}


def ids(client: duckdb.DuckDBPyConnection, table: str = "d.main.items") -> list[object]:
    return [row[0] for row in run_within(client, f"SELECT id FROM {table} ORDER BY id")]


def tables(client: duckdb.DuckDBPyConnection) -> list[object]:
    sql = "SELECT table_name FROM duckdb_tables() WHERE database_name = 'd' ORDER BY 1"
    return [row[0] for row in run_within(client, sql)]


def soon(what: Callable[[], object], expected: object) -> None:
    """The client hears of a change just after it is made."""
    deadline = time.monotonic() + 5
    while (found := what()) != expected:
        assert time.monotonic() < deadline, found
        time.sleep(0.02)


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


def test_grants_are_required(provider: Provider, server: Server) -> None:
    with pytest.raises(TypeError, match="grants"):
        server.add("d", provider.make(ROWS))  # type: ignore[call-arg]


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
        server.add("d", Functions(), grants={"select": True})  # type: ignore[dict-item]


def test_rpc_needs_a_grant(server: Server, host: str) -> None:
    functions = Functions()
    for name in ("main.open", "main.closed"):
        functions.rpc(name, lambda: pa.table({"id": [1]}, schema=IDS), returns=IDS)
    with pytest.raises(ValueError, match="main.open.*call"):
        server.add("d", functions, grants={"main.open": {"call": "1 = 1"}})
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
            server.set_grants("d", bad)  # type: ignore[arg-type]
        assert ids(client) == [1]
    server.set_grants("d", {})
    soon(lambda: tables(client), [])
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
    functions = Functions()
    functions.table("main.items", lambda: pa.table({"id": [1]}, schema=IDS))
    server.add("d", functions, grants={"*": {"select": "id > 1", "call": True}})
    client = connect(host, "ann/1")
    assert tables(client) == ["items"]
    functions.table("main.more", lambda: pa.table({"id": [1, 2]}, schema=IDS))
    soon(lambda: tables(client), ["items", "more"])
    assert ids(client, "d.main.more") == [2]
    other = pa.table({"name": ["a"]})
    with pytest.raises(ValueError, match="main.misfit"):
        functions.table("main.misfit", lambda: other)
    assert tables(client) == ["items", "more"]
    server.set_grants("d", {"*": {"select": True, "call": True}})
    functions.table("main.misfit", lambda: other)
    soon(lambda: tables(client), ["items", "misfit", "more"])
    functions.rpc("main.later", lambda: pa.table({"id": [7]}, schema=IDS), returns=IDS)
    called = "SELECT function_name FROM duckdb_functions() WHERE database_name = 'd'"
    soon(lambda: run_within(client, called), [("later",)])
    assert run_within(client, "SELECT * FROM d.later()") == [(7,)]


def write(path: Path, **columns: Any) -> Path:
    pq.write_table(pa.table(columns), path)
    return path


def test_file_table_added_while_served(tmp_path: Path, server: Server, host: str) -> None:
    files = Files({"main.items": write(tmp_path / "a.parquet", id=[1])})
    server.add("d", files, grants={"main.items": {"select": True}})
    client = connect(host, "ann/1")
    assert tables(client) == ["items"]
    files.add_table("main.more", write(tmp_path / "b.parquet", id=[2]))
    assert tables(client) == ["items"]
    server.set_grants("d", {"*": {"select": "id > 0"}})
    soon(lambda: tables(client), ["items", "more"])
    files.add_table("main.third", write(tmp_path / "c.parquet", id=[3]))
    soon(lambda: tables(client), ["items", "more", "third"])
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
    files = Files({"main.items": write(tmp_path / "a.parquet", id=[1])})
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
    soon(lambda: tables(client), ["items", "more"])


def test_files_sync(tmp_path: Path, server: Server, host: str, caplog: pytest.LogCaptureFixture) -> None:
    items, more = tmp_path / "a.parquet", tmp_path / "b.parquet"
    files = Files({"main.items": write(items, id=[1], tenant=[1]), "main.more": write(more, id=[2])})
    server.add("d", files, grants={"main.items": {"select": "tenant = $tenant"}, "main.more": {"select": True}})
    client = connect(host, "ann/1")
    assert run_within(client, "SELECT * FROM d.main.items") == [(1, 1)]

    write(items, name=["a"], tenant=[1])
    files.sync()
    soon(lambda: [c[0] for c in run_within(client, "DESCRIBE d.main.items")], ["name", "tenant"])
    assert run_within(client, "SELECT * FROM d.main.items") == [("a", 1)]
    assert not caplog.records

    more.unlink()
    files.sync()
    assert "main.more" in caplog.text and "no files" in caplog.text
    soon(lambda: tables(client), ["items"])

    write(more, id=[3])
    write(items, id=[1])
    files.sync()
    assert "main.items" in caplog.text
    soon(lambda: tables(client), ["more"])
    with pytest.raises(duckdb.Error):
        ids(client)
    files.add_table("main.third", more)

    caplog.clear()
    write(items, id=[1], tenant=[1])
    files.sync()
    assert not caplog.records
    soon(lambda: tables(client), ["items", "more"])


def test_custom_sync(server: Server, host: str, caplog: pytest.LogCaptureFixture) -> None:
    class Changing(CustomProvider):
        names = ("main.items",)

        def tables(self) -> dict[str, pa.Schema]:
            return dict.fromkeys(self.names, IDS)

        async def scan(self, table: str, columns: list[str], filters: list[Filter]) -> pa.Table:  # type: ignore[override]
            return pa.table({"id": [len(table)]}, schema=IDS).select(columns)

    changing = Changing()
    server.add("d", changing, grants={**READ, "main.items": {"select": True}})
    client = connect(host, "ann/1")
    assert tables(client) == ["items"]
    changing.names = ("main.b",)
    changing.sync()
    assert "main.items" in caplog.text
    soon(lambda: tables(client), ["b"])
    assert ids(client, "d.main.b") == [6]


def test_sync_before_it_is_served(tmp_path: Path) -> None:
    files = Files({"main.items": tmp_path / "none.parquet"})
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
        server.add("d", Postgres(**PG, sslmode="disable", **options), grants=READ)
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
