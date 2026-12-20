"""Tables of a ``PythonDatabase`` that are removed and replaced."""

from collections.abc import Callable
from typing import Any

import duckdb
import pytest
from helpers import assert_eventually_equals, connect, run_within, wait_until_open
from n6k_fusion import PythonDatabase, Rows, Server


@pytest.fixture
def functions(server: Server) -> PythonDatabase:
    functions = PythonDatabase()
    functions.table("items", lambda: {"id": [1]})
    server.add("d", functions)
    wait_until_open(server)
    return functions


@pytest.fixture
def con(functions: PythonDatabase, host: str) -> duckdb.DuckDBPyConnection:
    return connect(host, "ann/1")


def columns(con: duckdb.DuckDBPyConnection) -> list[tuple[Any, ...]]:
    sql = "SELECT table_name, column_name, data_type FROM duckdb_columns() WHERE database_name = 'd' ORDER BY ALL"
    return run_within(con, sql)


def rows(con: duckdb.DuckDBPyConnection, table: str = "items") -> list[tuple[Any, ...]]:
    return run_within(con, f"SELECT * FROM d.main.{table} ORDER BY ALL")


ITEMS = [("items", "id", "BIGINT")]


def test_remove(functions: PythonDatabase, con: duckdb.DuckDBPyConnection) -> None:
    functions.table("more", lambda: {"id": [2]})
    assert_eventually_equals(lambda: columns(con), [*ITEMS, ("more", "id", "BIGINT")])
    functions.remove_table("main.more")
    assert_eventually_equals(lambda: columns(con), ITEMS)
    with pytest.raises(ValueError, match="main.more is not a table"):
        functions.remove_table("more")
    functions.table("more", lambda: {"name": ["a"]})
    assert_eventually_equals(lambda: columns(con), [*ITEMS, ("more", "name", "VARCHAR")])
    assert rows(con, "more") == [("a",)]


def test_replace(functions: PythonDatabase, con: duckdb.DuckDBPyConnection) -> None:
    assert rows(con) == [(1,)]
    with pytest.raises(ValueError, match="already registered"):
        functions.table("items", lambda: {"id": [2]})
    functions.table("items", lambda: {"id": ["a"], "price": [2.5]}, replace=True)
    assert_eventually_equals(lambda: columns(con), [("items", "id", "VARCHAR"), ("items", "price", "DOUBLE")])
    assert rows(con) == [("a", 2.5)]
    functions.table("new", lambda: {"id": [3]}, replace=True)
    assert_eventually_equals(lambda: rows(con, "new"), [(3,)])


def test_rpc_that_changes_tables(functions: PythonDatabase, con: duckdb.DuckDBPyConnection, host: str) -> None:
    other = connect(host, "bob/2")
    assert columns(other) == ITEMS

    @functions.rpc("change", returns={"done": bool})
    def change(name: str) -> dict[str, list[bool]]:
        functions.table(name, lambda: {"name": ["a"]}, replace=True)
        if name != "items":
            functions.remove_table("items")
        return {"done": [True]}

    assert_eventually_equals(lambda: run_within(con, "SELECT * FROM d.main.change('items')"), [(True,)])
    assert_eventually_equals(lambda: [columns(con), columns(other)], [[("items", "name", "VARCHAR")]] * 2)
    assert run_within(con, "SELECT * FROM d.main.change('b')") == [(True,)]
    assert_eventually_equals(lambda: [columns(con), columns(other)], [[("b", "name", "VARCHAR")]] * 2)


@pytest.mark.parametrize(
    "replace, why",
    [
        (lambda db: db.table("items", lambda: 1 / 0, replace=True), "ZeroDivisionError"),
        (lambda db: db.table("items", lambda: {"a": [1]}, primary_keys=["id"], replace=True), "primary keys"),
        (lambda db: db.table("items", lambda: {"a": [1]}, grants={"select": "id = 1"}, replace=True), "main.items"),
        (lambda db: db.table("items", lambda: {"a": [1]}, grants={"insert": True}, replace=True), "no on_insert"),
    ],
    ids=["raises", "primary key", "filter", "hook"],
)
def test_bad_replacement_changes_nothing(
    functions: PythonDatabase,
    con: duckdb.DuckDBPyConnection,
    replace: Callable[[PythonDatabase], object],
    why: str,
) -> None:
    with pytest.raises(ValueError, match=why):
        replace(functions)
    assert (columns(con), rows(con)) == (ITEMS, [(1,)])
    functions.table("items", lambda: {"id": [2]}, replace=True)
    assert_eventually_equals(lambda: rows(con), [(2,)])


def test_grants_of_a_replaced_table(functions: PythonDatabase, con: duckdb.DuckDBPyConnection) -> None:
    saved: list[Rows] = []
    functions.table("items", lambda: {"id": [1, 2]}, on_insert=saved.append, replace=True)
    assert_eventually_equals(lambda: run_within(con, "INSERT INTO d.main.items VALUES (3)"), [(1,)])
    functions.table("items", lambda: {"id": [1, 2]}, grants={"select": "id = $tenant"}, replace=True)
    functions.table("items", lambda: {"id": [1, 2, 3], "n": [4, 5, 6]}, replace=True)
    assert_eventually_equals(lambda: rows(con), [(1, 4)])
    with pytest.raises(ValueError, match="main.items"):
        functions.table("items", lambda: {"other": [1]}, replace=True)
    functions.set_grants({"*": {"select": "id > 2"}})
    functions.table("items", lambda: {"id": [2, 3]}, replace=True)
    assert_eventually_equals(lambda: columns(con), ITEMS)
    assert rows(con) == [(3,)]


def test_removed_table_leaves_an_rpc_of_its_name_as_it_was(
    functions: PythonDatabase, con: duckdb.DuckDBPyConnection
) -> None:
    functions.rpc("items", lambda: {"id": [7]}, returns={"id": int})
    functions.rpc("shut", lambda: {"id": [7]}, returns={"id": int})
    functions.table("shut", lambda: {"id": [1]})
    functions.remove_table("items")
    assert_eventually_equals(lambda: run_within(con, "SELECT * FROM d.main.items()"), [(7,)])
    functions.set_grants({"*": {"call": True}, "shut": {"select": True}})
    functions.remove_table("shut")
    with pytest.raises(duckdb.Error, match="shut"):
        run_within(con, "SELECT * FROM d.main.shut()")


def test_grants_of_a_server(server: Server, host: str, caplog: pytest.LogCaptureFixture) -> None:
    functions = PythonDatabase()
    functions.table("items", lambda: {"id": [1, 2]})
    functions.set_grants({"main.items": {"select": "id > 1"}})
    server.add("d", functions)
    con = connect(host, "ann/1")
    assert rows(con) == [(2,)]
    with pytest.raises(ValueError, match="d: main.items"):
        functions.table("items", lambda: {"name": ["a"]}, replace=True)
    assert rows(con) == [(2,)]
    functions.remove_table("items")
    assert "main.items" in caplog.text
    assert columns(con) == ITEMS
    with pytest.raises(
        duckdb.Error, match='"d.main.items" cannot be served: it no longer exists in its source database'
    ):
        rows(con)
    functions.table("items", lambda: {"id": [1, 3]})
    assert_eventually_equals(lambda: rows(con), [(3,)])


def test_derived_of_a_replaced_table(functions: PythonDatabase, con: duckdb.DuckDBPyConnection) -> None:
    first = functions.table("items", lambda: {"id": [1]}, replace=True)
    first.derive("twice")(lambda rows: {"id": [i * 2 for i in rows["id"]]})
    assert_eventually_equals(lambda: rows(con, "twice"), [(2,)])
    source = [5]
    second = functions.table("items", lambda: {"id": list(source)}, replace=True)
    assert_eventually_equals(lambda: rows(con, "twice"), [(10,)])
    assert first() == second() == {"id": [5]}
    source[0] = 6
    second.clear()
    assert rows(con, "twice") == [(12,)]
    functions.table("items", lambda: {"name": ["a"]}, replace=True)
    with pytest.raises(duckdb.Error, match="KeyError.*id"):
        rows(con, "twice")
    twice = ("twice", "id", "BIGINT")
    assert_eventually_equals(lambda: columns(con), [("items", "name", "VARCHAR"), twice])
    assert rows(con) == [("a",)]
    second.derive("twice", replace=True)(lambda rows: {"n": [len(rows["name"])]})
    assert_eventually_equals(lambda: columns(con), [("items", "name", "VARCHAR"), ("twice", "n", "BIGINT")])
    assert rows(con, "twice") == [(1,)]


def test_table_with_derived_is_not_removed(functions: PythonDatabase, con: duckdb.DuckDBPyConnection) -> None:
    items = functions.table("items", lambda: {"id": [1]}, replace=True)
    twice = items.derive("twice")(lambda rows: rows)
    with pytest.raises(ValueError, match="main.items: main.twice is derived from it"):
        functions.remove_table("items")
    with pytest.raises(ValueError, match="main.items would be derived from itself"):
        twice.derive("items", replace=True)(lambda rows: rows)
    with pytest.raises(ValueError, match="main.items would be derived from itself"):
        items.derive("items", replace=True)(lambda rows: rows)
    assert rows(con) == [(1,)]
    functions.table("twice", lambda: {"id": [9]}, replace=True)
    functions.remove_table("items")
    with pytest.raises(ValueError, match="main.items has been removed"):
        items.derive("more")(lambda rows: rows)
    assert_eventually_equals(lambda: columns(con), [("twice", "id", "BIGINT")])


def test_view_of_a_changed_table(
    functions: PythonDatabase, con: duckdb.DuckDBPyConnection, caplog: pytest.LogCaptureFixture
) -> None:
    functions.add_view("v", "SELECT id FROM items", grants={"select": True})
    functions.remove_table("items")
    assert "main.v cannot be served" in caplog.text
    assert_eventually_equals(lambda: columns(con), [("v", "id", "BIGINT")])
    with pytest.raises(duckdb.Error, match='"d.main.v" cannot be served: it is a view'):
        rows(con, "v")
    functions.table("items", lambda: {"id": [2], "n": [3]})
    assert_eventually_equals(lambda: rows(con, "v"), [(2,)])


@pytest.mark.parametrize("returns", [None, {"id": int}], ids=["inferred", "declared"])
def test_before_it_is_served(server: Server, host: str, returns: Any) -> None:
    functions = PythonDatabase()
    for name in ("items", "gone"):
        functions.table(name, lambda: 1 / 0, returns=returns)
    functions.remove_table("gone")
    functions.table("items", lambda: {"id": [1]}, replace=True)
    functions.table("declared", lambda: {"id": [1]})
    functions.table("declared", lambda: {"id": [2]}, returns={"id": int}, replace=True)
    server.add("d", functions)
    con = connect(host, "ann/1")
    assert columns(con) == [("declared", "id", "BIGINT"), *ITEMS]
    assert (rows(con), rows(con, "declared")) == ([(1,)], [(2,)])


def test_function_that_changes_tables_as_it_is_opened(server: Server, host: str) -> None:
    functions = PythonDatabase()

    def first() -> dict[str, list[int]]:
        functions.remove_table("other")
        functions.table("items", lambda: {"id": [2]}, replace=True)
        return {"id": [1]}

    functions.table("items", first)
    functions.table("other", lambda: {"id": [1]})
    server.add("d", functions)
    con = connect(host, "ann/1")
    assert (columns(con), rows(con)) == (ITEMS, [(2,)])
