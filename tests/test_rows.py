"""What a write hook is given."""

from datetime import UTC, date, datetime, time
from decimal import Decimal
from typing import Any

import duckdb
import numpy as np
import polars as pl
import pyarrow as pa
import pytest
from helpers import assert_eventually_equals, run_within
from n6k_fusion import PythonDatabase, Rows

COLUMNS: dict[str, Any] = {
    "i": int,
    "small": "SMALLINT",
    "f": float,
    "b": bool,
    "s": str,
    "raw": bytes,
    "d": date,
    "t": time,
    "at": datetime,
    "zoned": "TIMESTAMPTZ",
    "price": "DECIMAL(9,2)",
    "many": list[int],
}
FIRST: dict[str, Any] = {
    "i": 1,
    "small": 2,
    "f": 1.5,
    "b": True,
    "s": "é",
    "raw": b"\x00",
    "d": date(1969, 12, 31),
    "t": time(23, 59, 59, 5),
    "at": datetime(1960, 1, 2, 3, 4, 5, 6),
    "zoned": datetime(2024, 1, 2, 3, 4, 5, 6, tzinfo=UTC),
    "price": Decimal("-1.50"),
    "many": [1, None],
}
NOTHING: dict[str, Any] = dict.fromkeys(COLUMNS)
VALUES = """(1, 2, 1.5, true, 'é', '\\x00'::BLOB, '1969-12-31', '23:59:59.000005', '1960-01-02 03:04:05.000006',
    '2024-01-02 03:04:05.000006+00', -1.5, [1, NULL])"""


class Saved:
    def __init__(self, database: PythonDatabase, client: duckdb.DuckDBPyConnection, url: str) -> None:
        self.database = database
        self.client = client
        client.execute("SET TimeZone = 'UTC'")
        client.execute(f"ATTACH 'n6k://{url}' AS db (TYPE n6k)")

    def __call__(self, columns: dict[str, Any], values: str) -> Rows:
        saved: list[Rows] = []
        empty: dict[str, list[Any]] = {name: [] for name in columns}
        self.database.table("t", lambda: empty, returns=columns, on_insert=saved.append)
        run_within(self.client, f"INSERT INTO db.t {values}")
        return saved[0]


@pytest.fixture
def saved(database: PythonDatabase, client: duckdb.DuckDBPyConnection, server_url: str) -> Saved:
    return Saved(database, client, server_url)


def test_each_form_as_often_as_wanted(saved: Saved) -> None:
    rows = saved(COLUMNS, f"VALUES {VALUES}, ({', '.join(['NULL'] * len(COLUMNS))})")
    for _ in range(2):
        assert len(rows) == 2
        assert rows.to_pylist() == [FIRST, NOTHING]
        assert rows.to_pydict() == {name: [value, None] for name, value in FIRST.items()}
        assert pa.table(rows).num_rows == 2
        assert pl.DataFrame(rows)["s"].to_list() == ["é", None]


def test_no_rows(saved: Saved) -> None:
    rows = saved(COLUMNS, f"SELECT * FROM (VALUES {VALUES}) WHERE false")
    assert (len(rows), rows.to_pylist()) == (0, [])
    assert rows.to_pydict() == {name: [] for name in COLUMNS}
    assert {name: len(array) for name, array in rows.to_numpy().items()} == dict.fromkeys(COLUMNS, 0)


def test_numpy(saved: Saved) -> None:
    arrays = saved(COLUMNS, f"VALUES {VALUES}").to_numpy()
    dtypes = {name: str(array.dtype) for name, array in arrays.items()}
    assert dtypes == {
        "i": "int64",
        "small": "int16",
        "f": "float64",
        "b": "bool",
        "s": "object",
        "raw": "object",
        "d": "datetime64[D]",
        "t": "timedelta64[us]",
        "at": "datetime64[us]",
        "zoned": "datetime64[us]",
        "price": "object",
        "many": "object",
    }
    assert arrays["d"][0] == np.datetime64("1969-12-31")
    assert arrays["at"][0] == np.datetime64("1960-01-02T03:04:05.000006")
    assert arrays["many"][0] == [1, None] and arrays["price"][0] == Decimal("-1.50")
    for array in arrays.values():
        assert not np.ma.isMaskedArray(array)
        with pytest.raises(ValueError, match="read-only"):
            array[0] = array[0]


def test_numpy_with_nulls_is_masked(saved: Saved) -> None:
    arrays = saved(COLUMNS, f"VALUES {VALUES}, ({', '.join(['NULL'] * len(COLUMNS))})").to_numpy()
    assert arrays["i"].dtype == "int64"
    for array in arrays.values():
        assert array.mask.tolist() == [False, True]


def test_numbers_are_not_copied(saved: Saved) -> None:
    rows = saved({"i": int, "at": datetime}, "VALUES (1, '2024-01-01'), (2, '2024-01-02')")
    table = pa.table(rows)
    assert table["i"].num_chunks == 1
    for name, array in rows.to_numpy().items():
        assert array.ctypes.data == table[name].chunk(0).buffers()[1].address


def test_batches_are_joined(saved: Saved) -> None:
    rows = saved({"i": int}, "SELECT i FROM range(10000) r(i)")
    assert pa.table(rows)["i"].num_chunks > 1
    assert sorted(rows.to_numpy()["i"].tolist()) == list(range(10_000))


def test_numpy_outlives_the_rows(saved: Saved) -> None:
    array = saved({"i": int}, "VALUES (7)").to_numpy()["i"]
    assert array.tolist() == [7]


def test_what_it_gives_can_be_returned(
    database: PythonDatabase, client: duckdb.DuckDBPyConnection, saved: Saved
) -> None:
    rows = saved(COLUMNS, f"VALUES {VALUES}, ({', '.join(['NULL'] * len(COLUMNS))})")
    # numpy has no timezones.
    plain = {name: declared for name, declared in COLUMNS.items() if name != "zoned"}
    database.table("again", rows.to_numpy, returns=plain)
    database.table("same", lambda: rows)
    expected = [tuple(value for name, value in row.items() if name != "zoned") for row in (FIRST, NOTHING)]
    assert_eventually_equals(lambda: run_within(client, "SELECT * FROM db.again"), expected)
    assert_eventually_equals(lambda: run_within(client, "SELECT * EXCLUDE zoned FROM db.same"), expected)
