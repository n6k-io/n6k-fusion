"""Tables of a ``PythonDatabase`` with ``scan=True``: called with columns and filters, each scan."""

import asyncio
from typing import TYPE_CHECKING, Any

import duckdb
import n6k_fusion
import pyarrow as pa
import pyarrow.compute as pc
import pytest
from helpers import EVERYTHING, assert_eventually_equals, connect, run_within, wait_until_open
from n6k_fusion import Filter, PythonDatabase, Rows, Server

PEOPLE = pa.schema([pa.field("id", pa.int64()), pa.field("name", pa.string())])
ROWS = pa.table({"id": pa.array([1, 2, 3], pa.int64()), "name": ["ann", "bob", "cy"]}, schema=PEOPLE)

Scans = list[tuple[list[str], list[Filter]]]


def served(server: Server, database: PythonDatabase, host: str, path: str = "ann/1") -> duckdb.DuckDBPyConnection:
    server.add("d", database, grants=EVERYTHING)
    wait_until_open(server)
    return connect(host, path)


def people(scans: Scans) -> PythonDatabase:
    database = PythonDatabase()

    @database.table("main.people", returns=PEOPLE, scan=True)
    def scan(columns: list[str], filters: list[Filter]) -> pa.Table:
        scans.append((columns, filters))
        return ROWS.select(columns)

    return database


def test_columns_and_filters(server: Server, host: str) -> None:
    scans: Scans = []
    con = served(server, people(scans), host)
    assert run_within(con, "SELECT name FROM d.main.people WHERE id > 1 ORDER BY 1") == [("bob",), ("cy",)]
    columns, filters = scans[-1]
    assert sorted(columns) == ["id", "name"]
    assert ("id", ">", 1) in filters


def test_filter_not_passed_is_still_applied(server: Server, host: str) -> None:
    scans: Scans = []
    con = served(server, people(scans), host)
    assert run_within(con, "SELECT id FROM d.main.people WHERE name LIKE 'b%'") == [(2,)]
    assert all(f[1] != "LIKE" for f in scans[-1][1])


def test_called_for_each_scan(server: Server, host: str) -> None:
    scans: Scans = []
    con = served(server, people(scans), host)
    run_within(con, "SELECT count(*) FROM d.main.people a JOIN d.main.people b USING (id)")
    run_within(con, "SELECT count(*) FROM d.main.people")
    assert len(scans) == 3


def test_sees_the_context_and_session(server: Server, host: str) -> None:
    database = PythonDatabase()

    @database.table("main.people", returns=PEOPLE, scan=True)
    def scan(columns: list[str], filters: list[Filter]) -> pa.Table:
        n6k_fusion.session()["n"] = n6k_fusion.session().get("n", 0) + 1
        return ROWS.filter(pc.equal(ROWS["name"], n6k_fusion.context()["sub"])).select(columns)

    con = served(server, database, host, "bob/1")
    assert run_within(con, "SELECT id FROM d.main.people") == [(2,)]


def test_async(server: Server, host: str) -> None:
    database = PythonDatabase()

    @database.table("main.people", returns=PEOPLE, scan=True)
    async def scan(columns: list[str], filters: list[Filter]) -> pa.Table:
        await asyncio.sleep(0)
        sub = n6k_fusion.context()["sub"]
        return ROWS.filter(pc.equal(ROWS["name"], sub)).select(columns)

    con = served(server, database, host, "cy/1")
    assert run_within(con, "SELECT id FROM d.main.people") == [(3,)]


def test_async_reader(server: Server, host: str) -> None:
    database = PythonDatabase()

    @database.table("main.people", returns=PEOPLE, scan=True)
    async def scan(columns: list[str], filters: list[Filter]) -> pa.RecordBatchReader:
        await asyncio.sleep(0)
        table = ROWS.select(columns)
        return pa.RecordBatchReader.from_batches(table.schema, table.to_batches())

    con = served(server, database, host)
    assert run_within(con, "SELECT id FROM d.main.people ORDER BY 1") == [(1,), (2,), (3,)]


def test_async_write_hook_sees_the_context(server: Server, host: str) -> None:
    inserted: list[tuple[object, list[dict[str, Any]]]] = []

    async def on_insert(rows: Rows) -> None:
        await asyncio.sleep(0)
        inserted.append((n6k_fusion.context()["sub"], rows.to_pylist()))

    database = PythonDatabase()
    database.table("main.people", lambda: ROWS, returns=PEOPLE, on_insert=on_insert)
    con = served(server, database, host)
    run_within(con, "INSERT INTO d.main.people VALUES (9, 'zed')")
    assert inserted == [("ann", [{"id": 9, "name": "zed"}])]


def test_needs_returns() -> None:
    with pytest.raises(ValueError, match="returns"):
        PythonDatabase().table("people", lambda columns, filters: ROWS, scan=True)  # type: ignore[call-overload]


def test_not_with_cache_false() -> None:
    with pytest.raises(ValueError, match="cache"):
        PythonDatabase().table(  # type: ignore[call-overload]
            "people", lambda columns, filters: ROWS, returns=PEOPLE, scan=True, cache=False
        )


def test_not_derived_from_or_called() -> None:
    table = PythonDatabase().table("people", lambda columns, filters: ROWS, returns=PEOPLE, scan=True)
    with pytest.raises(ValueError, match="scan"):
        table.derive("more")(lambda rows: rows)
    with pytest.raises(TypeError, match="scan"):
        table()


def test_replace(server: Server, host: str) -> None:
    scans: Scans = []
    database = people(scans)
    con = served(server, database, host)
    assert run_within(con, "SELECT count(*) FROM d.main.people") == [(3,)]
    database.table("main.people", lambda columns, filters: {"id": ["a"]}, returns={"id": str}, scan=True, replace=True)
    sql = "SELECT column_name, data_type FROM duckdb_columns() WHERE database_name = 'd'"
    assert_eventually_equals(lambda: run_within(con, sql), [("id", "VARCHAR")])
    assert run_within(con, "SELECT * FROM d.main.people") == [("a",)]


if TYPE_CHECKING:

    def async_with_typed_rows() -> None:
        async def scan(columns: list[str], filters: list[Filter]) -> dict[str, list[int]]:
            return {"id": [1]}

        PythonDatabase().table("people", scan, returns={"id": int}, scan=True)
        PythonDatabase().table("people", returns={"id": int}, scan=True)(scan)

    def wrong_arity() -> None:
        PythonDatabase().table("people", lambda: ROWS, returns=PEOPLE, scan=True)  # type: ignore[call-overload]

    def no_scan_with_columns() -> None:
        def scan(columns: list[str], filters: list[Filter]) -> pa.Table:
            return ROWS

        PythonDatabase().table("people", scan)  # type: ignore[arg-type]
