"""Grants: which tables and verbs a database exposes, and which rows each verb reaches."""

from collections.abc import Callable
from typing import Any

import duckdb
import pyarrow as pa
import pytest
from helpers import ITEMS, run_within, wait_until_open
from n6k_fusion import PythonDatabase, Server
from test_writes import Recorder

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
        database = PythonDatabase()
        database.table("main.items", lambda: ROWS, primary_keys=["id"], on_insert=recorder)
        database.table("main.hidden", lambda: ROWS)
        database.set_grants(grants)
        server.add("g", database)
        client.execute(f"ATTACH 'n6k://{server_url}' AS g (TYPE n6k)")
        return recorder

    return serve


def test_ungranted_verb_is_refused(serve: Callable[..., Recorder], client: duckdb.DuckDBPyConnection) -> None:
    recorder = serve({"main.items": {"select": True}})
    verbs = client.execute("SELECT verbs FROM n6k_table_permissions('g') WHERE name = 'items'").fetchall()
    assert verbs == [(["select"],)]
    with pytest.raises(duckdb.Error, match="does not have 'insert' permission"):
        run_within(client, "INSERT INTO g.main.items VALUES (7, 'no', 1.0, 'x')")
    assert recorder.calls == []


@pytest.mark.parametrize(
    "grants, message",
    [
        ({"main.items": {"select": "cat = = 'x'"}}, "main.items"),
        ({"main.items": {"select": "nope = 1"}}, "nope"),
        ({"main.items": {"select": "id = price"}}, "a BIGINT and a DOUBLE cannot be compared without a cast"),
        ({"main.items": {"select": "name > 10"}}, "a VARCHAR and a BIGINT cannot be compared without a cast"),
        ({"main.missing": {"select": True}}, "main.missing"),
        ({"main.items": {"drop": True}}, "drop"),
        ({"main.items": {"select": 3}}, "select"),
        ({"main.items": {"update": {"using": "nope = 1"}}}, "nope"),
        ({"main.items": {"update": {"check": "nope = 1"}}}, "nope"),
        ({"main.items": {"update": {"where": "id = 1"}}}, "'using' and 'check'"),
        ({"main.items": {"update": {"using": False}}}, "update using"),
        ({"main.items": {"update": {}}}, "update"),
        ({"main.items": {"insert": {"using": "id = 1"}}}, "'check'"),
        ({"main.items": {"select": {"using": "id = 1"}}}, "select"),
        ({"items": {"select": "id = 1"}, "main.items": {"select": True}}, "main.items: select is granted twice"),
    ],
)
def test_bad_grants_fail_at_opening(server: Server, grants: dict[str, dict[str, Any]], message: str) -> None:
    database = PythonDatabase()
    # It takes updates, so that what is wrong is their filter.
    database.table("main.items", lambda: ROWS, primary_keys=["id"], on_update=lambda rows, columns: None)
    with pytest.raises(ValueError, match=message):
        database.set_grants(grants)
        server.add("g", database)
        wait_until_open(server)
