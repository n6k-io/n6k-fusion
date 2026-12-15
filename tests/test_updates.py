"""UPDATE and DELETE by primary key, handed to Python at COMMIT, under grants."""

from collections.abc import Callable
from typing import Any

import duckdb
import pyarrow as pa
import pytest

from n6k_fusion import Database, Server

from test_attach import run_within
from test_writes import ITEMS

ROWS = pa.table(
    {
        "id": pa.array([1, 2, 3, 4], pa.int64()),
        "name": ["a", "b", "c", "d"],
        "price": [1.0, 2.0, 3.0, 10.0],
        "cat": ["x", "y", "x", "y"],
    },
    schema=ITEMS,
)


class Hooks:
    def __init__(self) -> None:
        self.updates: list[tuple[list[str], list[dict[str, object]]]] = []
        self.deletes: list[list[dict[str, object]]] = []

    def update(self, rows: pa.Table, columns: list[str]) -> None:
        self.updates.append((columns, sorted(rows.to_pylist(), key=lambda r: r["id"])))

    def delete(self, keys: pa.Table) -> None:
        self.deletes.append(sorted(keys.to_pylist(), key=lambda r: r["id"]))


@pytest.fixture
def serve(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> Callable[..., Hooks]:
    def serve(grants: dict[str, dict[str, Any]] | None = None, primary_keys: tuple[str, ...] = ("id",)) -> Hooks:
        hooks = Hooks()
        database = Database(grants=grants)
        database.table(
            "main.items",
            lambda: ROWS,
            primary_keys=primary_keys,
            on_update=hooks.update,
            on_delete=hooks.delete,
        )
        server.add("w", database)
        client.execute(f"ATTACH 'n6k://{server_url}' AS w (TYPE n6k)")
        return hooks

    return serve


def test_update_one(serve: Callable[..., Hooks], client: duckdb.DuckDBPyConnection) -> None:
    hooks = serve()
    assert run_within(client, "UPDATE w.main.items SET price = price + 1 WHERE id = 2") == [(1,)]
    assert hooks.updates == [(["price"], [{"id": 2, "price": 3.0}])]


def test_update_many_columns(serve: Callable[..., Hooks], client: duckdb.DuckDBPyConnection) -> None:
    hooks = serve()
    assert run_within(client, "UPDATE w.main.items SET name = 'q', price = 0 WHERE cat = 'x'") == [(2,)]
    assert hooks.updates == [
        (["name", "price"], [{"id": 1, "name": "q", "price": 0.0}, {"id": 3, "name": "q", "price": 0.0}])
    ]


def test_update_every_row(serve: Callable[..., Hooks], client: duckdb.DuckDBPyConnection) -> None:
    hooks = serve()
    assert run_within(client, "UPDATE w.main.items SET cat = 'z'") == [(4,)]
    assert [r["id"] for r in hooks.updates[0][1]] == [1, 2, 3, 4]


def test_delete(serve: Callable[..., Hooks], client: duckdb.DuckDBPyConnection) -> None:
    hooks = serve()
    assert run_within(client, "DELETE FROM w.main.items WHERE price > 2") == [(2,)]
    assert hooks.deletes == [[{"id": 3}, {"id": 4}]]


def test_delete_nothing_calls_nothing(serve: Callable[..., Hooks], client: duckdb.DuckDBPyConnection) -> None:
    hooks = serve()
    assert run_within(client, "DELETE FROM w.main.items WHERE price > 100") == [(0,)]
    assert hooks.deletes == []


def test_rollback(serve: Callable[..., Hooks], client: duckdb.DuckDBPyConnection) -> None:
    hooks = serve()
    client.execute("BEGIN")
    run_within(client, "UPDATE w.main.items SET price = 0 WHERE id = 1")
    run_within(client, "ROLLBACK")
    client.execute("BEGIN")
    run_within(client, "DELETE FROM w.main.items WHERE id = 2")
    run_within(client, "ROLLBACK")
    assert hooks.updates == [] and hooks.deletes == []


def test_needs_a_primary_key(serve: Callable[..., Hooks], client: duckdb.DuckDBPyConnection) -> None:
    hooks = serve(primary_keys=())
    with pytest.raises(duckdb.Error, match="primary key"):
        run_within(client, "DELETE FROM w.main.items WHERE id = 1")
    assert hooks.deletes == []


def test_update_filter_limits_rows(serve: Callable[..., Hooks], client: duckdb.DuckDBPyConnection) -> None:
    hooks = serve(grants={"main.items": {"select": True, "update": "cat = 'x'", "delete": "cat = 'y'"}})
    assert run_within(client, "UPDATE w.main.items SET price = 0") == [(2,)]
    assert [r["id"] for r in hooks.updates[0][1]] == [1, 3]
    assert run_within(client, "DELETE FROM w.main.items") == [(2,)]
    assert hooks.deletes == [[{"id": 2}, {"id": 4}]]


def test_update_filter_checks_new_values(serve: Callable[..., Hooks], client: duckdb.DuckDBPyConnection) -> None:
    hooks = serve(grants={"main.items": {"select": True, "update": "cat = 'x'"}})
    with pytest.raises(duckdb.Error, match="update policy"):
        run_within(client, "UPDATE w.main.items SET cat = 'y' WHERE id = 1")
    assert hooks.updates == []


def test_ungranted_delete_is_refused(serve: Callable[..., Hooks], client: duckdb.DuckDBPyConnection) -> None:
    hooks = serve(grants={"main.items": {"select": True, "update": True}})
    with pytest.raises(duckdb.Error):
        run_within(client, "DELETE FROM w.main.items WHERE id = 1")
    assert hooks.deletes == []


class Store(Database):
    def __init__(self) -> None:
        super().__init__()
        self.calls: list[tuple[str, str, object]] = []

    def tables(self) -> dict[str, pa.Schema]:
        return {"main.items": ITEMS}

    def primary_keys(self) -> dict[str, list[str]]:
        return {"main.items": ["id"]}

    def scan(self, table: str, columns: list[str], filters: list[tuple[str, str, object]]) -> pa.Table:
        return ROWS.select(columns)

    def update(self, table: str, rows: pa.Table, columns: list[str]) -> None:
        self.calls.append(("update", table, (columns, rows.to_pylist())))

    def delete(self, table: str, keys: pa.Table) -> None:
        self.calls.append(("delete", table, keys.to_pylist()))


def test_subclass_update_and_delete(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    store = Store()
    server.add("s", store)
    client.execute(f"ATTACH 'n6k://{server_url}' AS s (TYPE n6k)")
    assert run_within(client, "UPDATE s.main.items SET price = 9 WHERE id = 1") == [(1,)]
    assert run_within(client, "DELETE FROM s.main.items WHERE id = 4") == [(1,)]
    assert store.calls == [
        ("update", "main.items", (["price"], [{"id": 1, "price": 9.0}])),
        ("delete", "main.items", [{"id": 4}]),
    ]
