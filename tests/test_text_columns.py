"""Text that Arrow holds in another way: pandas categoricals, and ``large_string``."""

from typing import Any

import duckdb
import pyarrow as pa
import pytest
from helpers import EVERYTHING, run_within
from n6k_fusion import CustomProvider, PythonDatabase, Rows, Server

KINDS = {"dictionary": pa.dictionary(pa.int8(), pa.string()), "large": pa.large_string(), "view": pa.string_view()}


class Computed(CustomProvider):
    def __init__(self, rows: pa.Table) -> None:
        super().__init__(grants=EVERYTHING)
        self.rows = rows
        self.saved: list[pa.Table] = []

    def tables(self) -> dict[str, pa.Schema]:
        return {"main.t": self.rows.schema}

    def scan(self, table: str, columns: list[str], filters: list[tuple[str, str, object]]) -> pa.Table:
        return self.rows.select(columns)

    def insert(self, table: str, rows: Rows) -> None:
        self.saved.append(rows)


@pytest.mark.parametrize("provider", ["functions", "subclass"])
@pytest.mark.parametrize("kind", KINDS)
def test_text(kind: str, provider: str, server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    days: Any = pa.array(["sat", "sun", None, "sat"]).cast(KINDS[kind])
    rows = pa.table({"id": pa.array([1, 2, 3, 4], pa.int64()), "day": days})
    computed = Computed(rows)
    if provider == "functions":
        functions = PythonDatabase()
        functions.table("main.t", lambda: rows, on_insert=computed.saved.append)
        server.add("d", functions)
    else:
        server.add("d", computed)
    client.execute(f"ATTACH 'n6k://{server_url}' AS d (TYPE n6k)")
    assert run_within(client, "SELECT id, day FROM d.main.t ORDER BY id") == [
        (1, "sat"),
        (2, "sun"),
        (3, None),
        (4, "sat"),
    ]
    assert run_within(client, "SELECT id FROM d.main.t WHERE day = 'sat' ORDER BY id") == [(1,), (4,)]
    assert run_within(client, "SELECT id FROM d.main.t WHERE day LIKE 's_n'") == [(2,)]
    grouped = "SELECT day, count(*) FROM d.main.t GROUP BY day ORDER BY day NULLS LAST"
    assert run_within(client, grouped) == [("sat", 2), ("sun", 1), (None, 1)]
    assert run_within(client, "SELECT max(upper(day)) FROM d.main.t") == [("SUN",)]
    assert run_within(client, "INSERT INTO d.main.t VALUES (5, 'mon'), (6, NULL)") == [(2,)]
    assert computed.saved[0].to_pylist() == [{"id": 5, "day": "mon"}, {"id": 6, "day": None}]
