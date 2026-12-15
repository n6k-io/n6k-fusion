"""A client's expression that fails on a row its grants hide must not tell of it: tables Python computes.
Postgres tables: `test_postgres_changes.py`."""

import copy
import json

import pyarrow as pa
import pytest

from n6k_fusion import Database, Server

from test_postgres_changes import FAILS_ON_TEXT, change, detail_of
from test_security import SCAN, read_rel, run_plan
from test_updates import Hooks
from test_write_catalog import write_plan
from test_writes import ITEMS

ROWS = pa.table(
    {"id": [1, 2, 3], "name": ["HIDDEN", "5", "7"], "price": [1.0, 2.0, 3.0], "cat": ["x", "y", "y"]}, schema=ITEMS
)
READ = {"main.items": {"select": "cat = 'y'", "update": True, "delete": True}}


class Computed(Database):
    def __init__(self) -> None:
        super().__init__(grants=READ)
        self.hooks = Hooks()
        self.asked: list[tuple[list[str], list[tuple[str, str, object]]]] = []

    def tables(self) -> dict[str, pa.Schema]:
        return {"main.items": ITEMS}

    def primary_keys(self) -> dict[str, list[str]]:
        return {"main.items": ["id"]}

    def scan(self, table: str, columns: list[str], filters: list[tuple[str, str, object]]) -> pa.Table:
        self.asked.append((columns, filters))
        return ROWS.select(columns)

    def update(self, table: str, rows: pa.Table, columns: list[str]) -> None:
        self.hooks.update(rows, columns)

    def delete(self, table: str, keys: pa.Table) -> None:
        self.hooks.delete(keys)


def of_functions() -> tuple[Database, Hooks]:
    hooks = Hooks()
    database = Database(grants=READ)
    database.table("main.items", lambda: ROWS, primary_keys=("id",), on_update=hooks.update, on_delete=hooks.delete)
    return database, hooks


def computed() -> tuple[Database, Hooks]:
    database = Computed()
    return database, database.hooks


def reading(condition: dict[str, object] | None, project: list[int] | None = None) -> dict[str, object]:
    functions = json.loads(write_plan("update", ""))
    plan = copy.deepcopy(SCAN)
    plan.update({k: functions[k] for k in ("extensions", "extensionUris")})
    read = read_rel(plan)
    read["namedTable"]["names"] = ["pg", "main", "items"]
    del read["projection"]
    if project is not None:
        read["projection"] = {"select": {"structItems": [{"field": i} for i in project]}}
    root = plan["relations"][0]["root"]
    relation: dict[str, object] = {"read": read}
    if condition is not None:
        relation = {"filter": {"input": relation, "condition": condition}}
    root["input"]["extensionSingle"]["input"] = relation
    root["names"] = [f"c{i}" for i in range(4 if project is None else len(project))]
    return plan


@pytest.mark.parametrize("make", [of_functions, computed])
async def test_failing_condition_on_a_read(server: Server, server_url: str, make: object) -> None:
    database, _ = make()  # type: ignore[operator]
    server.add("pg", database)
    end, seen = await run_plan(server_url, reading(FAILS_ON_TEXT), catalog="pg")
    assert "exception_message" not in end, end
    assert b"HIDDEN" not in seen


@pytest.mark.parametrize("make", [of_functions, computed])
@pytest.mark.parametrize("verb", ["update", "delete"])
async def test_failing_condition_on_a_change(server: Server, server_url: str, make: object, verb: str) -> None:
    database, hooks = make()  # type: ignore[operator]
    server.add("pg", database)
    plan = json.loads(write_plan(verb, ""))
    detail_of(plan)["condition"] = FAILS_ON_TEXT
    assert await change(server_url, json.dumps(plan)) is None
    changed = hooks.updates[0][1] if verb == "update" else hooks.deletes[0]
    assert [row["id"] for row in changed] == [2]


async def test_filter_column_need_not_be_read(server: Server, server_url: str) -> None:
    """The grant's column is asked of `scan`, though the client wants another."""
    database = Computed()
    server.add("pg", database)
    end, seen = await run_plan(server_url, reading(None, [1]), catalog="pg")
    assert "exception_message" not in end and b"HIDDEN" not in seen
    [(columns, filters)] = database.asked
    assert sorted(columns) == ["cat", "name"] and ("cat", "=", "y") in filters
