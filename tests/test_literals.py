"""Literals the client can only send as text, or without a type."""

from collections.abc import Callable

import duckdb
import pyarrow as pa
import pytest
from helpers import run_within
from n6k_fusion import PythonDatabase

T = pa.table(
    {
        "id": pa.array([1, 2], pa.int64()),
        "b": pa.array([b"\x00\xff\\a'", b"plain"]),
        "f": [float("inf"), 1.5],
        "s": ["x", "y"],
    }
)


@pytest.fixture
def updated(database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection) -> Callable[[str], object]:
    """What an UPDATE of one column hands to Python."""
    got: list[dict[str, object]] = []
    database.table("main.t", lambda: T, primary_keys=("id",), on_update=lambda rows, _: got.extend(rows.to_pylist()))
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")

    def updated(assignment: str) -> object:
        run_within(client, f"UPDATE db.main.t SET {assignment} WHERE id = 2")
        return got[-1][assignment.split()[0]]

    return updated


BYTES = r"'\x00\xFF\x5Ca\x27'::BLOB"


def test_bytes(updated: Callable[[str], object], client: duckdb.DuckDBPyConnection) -> None:
    assert run_within(client, f"SELECT id FROM db.main.t WHERE b = {BYTES}") == [(1,)]
    assert updated(f"b = {BYTES}") == b"\x00\xff\\a'"


def test_lists(updated: Callable[[str], object], client: duckdb.DuckDBPyConnection) -> None:
    t = "db.main.t"
    assert run_within(client, f"SELECT id FROM {t} WHERE list_contains(['x', 'it''s, y'], s)") == [(1,)]
    months = f"SELECT (['jan', 'feb'])[id], list_extract([10, NULL], id) FROM {t} ORDER BY id"
    assert run_within(client, months) == [("jan", 10), ("feb", None)]


def test_null_and_infinity(updated: Callable[[str], object], client: duckdb.DuckDBPyConnection) -> None:
    assert updated("s = NULL") is None
    assert updated("f = '-inf'::DOUBLE") == float("-inf")
    assert run_within(client, "SELECT id FROM db.main.t WHERE f = 'inf'::DOUBLE") == [(1,)]
