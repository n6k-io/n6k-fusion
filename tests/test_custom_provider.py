"""A Database subclass that computes its own tables."""

import asyncio
from typing import Any

import duckdb
import pyarrow as pa
import pytest
from helpers import EVERYTHING, run_within, wait_until_open
from n6k_fusion import CustomProvider, Rows, Server

ODD = pa.opaque(pa.int64(), "thing", "vendor")

PEOPLE = pa.schema([pa.field("id", pa.int64()), pa.field("name", pa.string())])
ROWS = pa.table({"id": pa.array([1, 2, 3], pa.int64()), "name": ["ann", "bob", "cy"]}, schema=PEOPLE)


class Crm(CustomProvider):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(grants=EVERYTHING, **kwargs)
        self.scans: list[tuple[str, list[str], list[tuple[str, str, object]]]] = []
        self.inserted: list[tuple[str, list[dict[str, object]]]] = []

    def tables(self) -> dict[str, pa.Schema]:
        return {"main.people": PEOPLE}

    def scan(self, table: str, columns: list[str], filters: list[tuple[str, str, object]]) -> pa.Table:
        self.scans.append((table, columns, filters))
        return ROWS.select(columns)

    def insert(self, table: str, rows: Rows) -> None:
        self.inserted.append((table, rows.to_pylist()))


class ReadOnly(CustomProvider):
    def tables(self) -> dict[str, pa.Schema]:
        return {"main.people": PEOPLE}

    def scan(self, table: str, columns: list[str], filters: list[tuple[str, str, object]]) -> pa.Table:
        return ROWS.select(columns)


class AsyncCrm(ReadOnly):
    async def scan(self, table: str, columns: list[str], filters: list[tuple[str, str, object]]) -> pa.Table:
        await asyncio.sleep(0)
        return ROWS.select(columns)


class Liar(ReadOnly):
    def scan(self, table: str, columns: list[str], filters: list[tuple[str, str, object]]) -> pa.Table:
        return pa.table({"other": [1]})


def attach(server: Server, server_url: str, client: duckdb.DuckDBPyConnection, database: CustomProvider) -> None:
    server.add("crm", database)
    client.execute(f"ATTACH 'n6k://{server_url}' AS crm (TYPE n6k)")


def test_select(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    crm = Crm()
    attach(server, server_url, client, crm)
    assert run_within(client, "SELECT * FROM crm.main.people") == [(1, "ann"), (2, "bob"), (3, "cy")]
    assert crm.scans[-1] == ("main.people", ["id", "name"], [])


def test_projection_reaches_scan(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    crm = Crm()
    attach(server, server_url, client, crm)
    assert run_within(client, "SELECT name FROM crm.main.people") == [("ann",), ("bob",), ("cy",)]
    assert crm.scans[-1][1] == ["name"]


def test_filters_are_hints(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    crm = Crm()
    attach(server, server_url, client, crm)
    assert run_within(client, "SELECT id FROM crm.main.people WHERE id > 1") == [(2,), (3,)]
    assert ("id", ">", 1) in crm.scans[-1][2]


def test_insert(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    crm = Crm()
    attach(server, server_url, client, crm)
    assert run_within(client, "INSERT INTO crm.main.people VALUES (9, 'zed')") == [(1,)]
    assert crm.inserted == [("main.people", [{"id": 9, "name": "zed"}])]


def test_without_insert_is_read_only(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    attach(server, server_url, client, ReadOnly(grants=EVERYTHING))
    with pytest.raises(duckdb.Error, match="does not have 'insert' permission"):
        run_within(client, "INSERT INTO crm.main.people VALUES (9, 'zed')")


def test_async_scan(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    attach(server, server_url, client, AsyncCrm(grants=EVERYTHING))
    assert run_within(client, "SELECT count(*) FROM crm.main.people") == [(3,)]


def test_wrong_scan_result_is_an_error(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    attach(server, server_url, client, Liar(grants=EVERYTHING))
    with pytest.raises(duckdb.Error, match="main.people"):
        run_within(client, "SELECT * FROM crm.main.people")


class Odd(ReadOnly):
    """``main.people``, and then a table with a column of a type that is not supported too."""

    is_odd = True

    def tables(self) -> dict[str, pa.Schema]:
        odd = {"main.odd": pa.schema({"id": pa.int64(), "took": ODD})}
        return {"main.people": PEOPLE, **(odd if self.is_odd else {})}

    def scan(self, table: str, columns: list[str], filters: list[tuple[str, str, object]]) -> pa.Table:
        if table == "main.people":
            return super().scan(table, columns, filters)
        return pa.table({"id": [1], "took": pa.array([1], pa.int64()).cast(ODD)}).select(columns)


@pytest.mark.parametrize("synced", [False, True])
def test_unsupported_column_is_not_read(
    server: Server, server_url: str, client: duckdb.DuckDBPyConnection, synced: bool
) -> None:
    odd = Odd(grants=EVERYTHING)
    odd.is_odd = not synced
    server.add("crm", odd)
    wait_until_open(server)
    if synced:
        odd.is_odd = True
        odd.sync()
    client.execute(f"ATTACH 'n6k://{server_url}' AS crm (TYPE n6k)")
    assert run_within(client, "SELECT id FROM crm.main.odd WHERE took IS NOT NULL") == [(1,)]
    for sql in ["SELECT took FROM crm.main.odd", "SELECT took::VARCHAR FROM crm.main.odd"]:
        with pytest.raises(duckdb.Error, match='column "took": arrow.opaque is not a type n6k-fusion supports'):
            run_within(client, sql)
