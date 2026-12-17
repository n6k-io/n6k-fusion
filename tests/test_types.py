"""Types a client has its own names for, from a table to it and back."""

from typing import Any

import duckdb
import pyarrow as pa
import pytest
from helpers import run_within
from n6k_fusion import PythonDatabase

NAMED: dict[str, tuple[pa.DataType, Any, str]] = {
    "UTINYINT": (pa.uint8(), 2**8 - 1, "255"),
    "USMALLINT": (pa.uint16(), 2**16 - 1, "65535"),
    "UINTEGER": (pa.uint32(), 2**32 - 1, "4294967295"),
    "UBIGINT": (pa.uint64(), 2**64 - 1, "18446744073709551615"),
    "TIMESTAMP_S": (pa.timestamp("s"), 1, "1970-01-01 00:00:01"),
    "TIMESTAMP_MS": (pa.timestamp("ms"), 1, "1970-01-01 00:00:00.001"),
    "TIMESTAMP_NS": (pa.timestamp("ns"), 1, "1970-01-01 00:00:00.000000001"),
    "UBIGINT[]": (pa.list_(pa.uint64()), [2**64 - 1, None], "[18446744073709551615, NULL]"),
}


@pytest.mark.parametrize("name", NAMED)
def test_read_filtered_and_inserted(
    database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection, name: str
) -> None:
    of, value, text = NAMED[name]
    inserted: list[pa.Table] = []
    held = pa.table({"id": [1, 2], "v": pa.array([value, None], of)})
    database.table("t", lambda: held, on_insert=lambda rows: inserted.append(pa.table(rows)))
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    run_within(client, "CREATE TABLE memory.read AS FROM db.t")
    read = f"SELECT typeof(v), v = '{text}'::{name} FROM memory.read ORDER BY id"
    assert client.execute(read).fetchall() == [(name, True), (name, None)]
    assert run_within(client, "SELECT id FROM db.t WHERE v IS NULL") == [(2,)]
    if not name.endswith("[]"):
        assert run_within(client, f"SELECT id FROM db.t WHERE v = '{text}'::{name}") == [(1,)]
    run_within(client, f"INSERT INTO db.t SELECT 3, '{text}'::{name}")
    assert inserted[0]["v"].type == of
    assert inserted[0]["v"].combine_chunks().equals(held["v"].combine_chunks().slice(0, 1))
