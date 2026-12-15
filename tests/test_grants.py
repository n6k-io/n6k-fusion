"""Grants: which tables and verbs a database exposes, and which rows each verb reaches."""

import copy
from collections.abc import Callable
from typing import Any

import duckdb
import pyarrow as pa
import pytest

from n6k_fusion import Database, Server

from test_attach import run_within
from test_security import SCAN, assert_refused, read_rel, run_plan
from test_writes import ITEMS, Recorder

ROWS = pa.table(
    {
        "id": pa.array([1, 2, 3], pa.int64()),
        "name": ["a", "b", "c"],
        "price": [1.0, 2.0, 3.0],
        "cat": ["x", "y", "x"],
    },
    schema=ITEMS,
)


@pytest.fixture
def serve(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> Callable[..., Recorder]:
    """Adds a database named ``g`` holding ``items`` and ``hidden`` under ``grants``; attaches it."""

    def serve(grants: dict[str, dict[str, Any]]) -> Recorder:
        recorder = Recorder()
        database = Database(grants=grants)
        database.table("main.items", lambda: ROWS, primary_keys=["id"], on_insert=recorder)
        database.table("main.hidden", lambda: ROWS)
        server.add("g", database)
        client.execute(f"ATTACH 'n6k://{server_url}' AS g (TYPE n6k)")
        return recorder

    return serve


def test_select_filter_hides_rows(serve: Callable[..., Recorder], client: duckdb.DuckDBPyConnection) -> None:
    serve({"main.items": {"select": "cat = 'x'"}})
    assert sorted(run_within(client, "SELECT id FROM g.main.items")) == [(1,), (3,)]
    assert run_within(client, "SELECT count(*), sum(price) FROM g.main.items") == [(2, 4.0)]
    assert run_within(client, "SELECT id FROM g.main.items WHERE cat = 'y'") == []


def test_select_true_reaches_every_row(serve: Callable[..., Recorder], client: duckdb.DuckDBPyConnection) -> None:
    serve({"main.items": {"select": True}})
    assert run_within(client, "SELECT count(*) FROM g.main.items") == [(3,)]


def test_ungranted_table_is_not_listed(serve: Callable[..., Recorder], client: duckdb.DuckDBPyConnection) -> None:
    serve({"main.items": {"select": True}})
    tables = client.execute("SELECT table_name FROM duckdb_tables() WHERE database_name = 'g'").fetchall()
    assert tables == [("items",)]


async def test_ungranted_table_is_not_reachable(server: Server, server_url: str) -> None:
    database = Database(grants={"main.items": {"select": True}})
    database.table("main.items", lambda: ROWS)
    database.table("main.hidden", lambda: ROWS)
    server.add("g", database)
    plan = copy.deepcopy(SCAN)
    read_rel(plan)["namedTable"]["names"] = ["g", "main", "hidden"]
    assert_refused(*await run_plan(server_url, plan, catalog="g"))


def test_insert_check_refuses_rows(serve: Callable[..., Recorder], client: duckdb.DuckDBPyConnection) -> None:
    recorder = serve({"main.items": {"select": True, "insert": "cat = 'x'"}})
    assert run_within(client, "INSERT INTO g.main.items VALUES (7, 'ok', 1.0, 'x')") == [(1,)]
    with pytest.raises(duckdb.Error, match="insert policy"):
        run_within(client, "INSERT INTO g.main.items VALUES (8, 'no', 1.0, 'y')")
    assert [[row["id"] for row in call] for call in recorder.calls] == [[7]]


def test_ungranted_verb_is_refused(serve: Callable[..., Recorder], client: duckdb.DuckDBPyConnection) -> None:
    recorder = serve({"main.items": {"select": True}})
    verbs = client.execute("SELECT verbs FROM n6k_table_permissions('g') WHERE name = 'items'").fetchall()
    assert verbs == [(["select"],)]
    with pytest.raises(duckdb.Error):
        run_within(client, "INSERT INTO g.main.items VALUES (7, 'no', 1.0, 'x')")
    assert recorder.calls == []


@pytest.mark.parametrize(
    "grants, message",
    [
        ({"main.items": {"select": "cat = = 'x'"}}, "main.items"),
        ({"main.items": {"select": "nope = 1"}}, "nope"),
        ({"main.missing": {"select": True}}, "main.missing"),
        ({"main.items": {"drop": True}}, "drop"),
        ({"main.items": {"select": 3}}, "select"),
    ],
)
def test_bad_grants_fail_at_add(server: Server, grants: dict[str, dict[str, Any]], message: str) -> None:
    database = Database(grants=grants)
    database.table("main.items", lambda: ROWS)
    with pytest.raises(ValueError, match=message):
        server.add("g", database)
