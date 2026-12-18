"""Types a client has its own names for, from a table to it and back."""

from typing import Any

import duckdb
import pyarrow as pa
import pytest
from helpers import connect, run_within
from n6k_fusion import PythonDatabase, Server

NAMED: dict[str, tuple[pa.DataType, Any, str]] = {
    "UTINYINT": (pa.uint8(), 2**8 - 1, "255"),
    "USMALLINT": (pa.uint16(), 2**16 - 1, "65535"),
    "UINTEGER": (pa.uint32(), 2**32 - 1, "4294967295"),
    "UBIGINT": (pa.uint64(), 2**64 - 1, "18446744073709551615"),
    "TIMESTAMP_S": (pa.timestamp("s"), 1, "1970-01-01 00:00:01"),
    "TIMESTAMP_MS": (pa.timestamp("ms"), 1, "1970-01-01 00:00:00.001"),
    "TIMESTAMP_NS": (pa.timestamp("ns"), 1, "1970-01-01 00:00:00.000000001"),
    "INTERVAL": (pa.duration("ms"), 86_401_000, "1 day 00:00:01"),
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


def test_unsupported_column_is_read_only_as_text(
    database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    held = pa.table({"id": [1, 2], "took": pa.array([1.5, None], pa.float16())})
    database.table("t", lambda: held)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    assert [row[:2] for row in client.execute("DESCRIBE db.t").fetchall()][1] == ("took", "n6k_unsupported")
    assert run_within(client, "SELECT took::VARCHAR FROM db.t ORDER BY id") == [("1.5",), (None,)]
    assert run_within(client, "SELECT id FROM db.t WHERE took::VARCHAR = '1.5'") == [(1,)]
    for sql in ["SELECT took FROM db.t", "SELECT id FROM db.t ORDER BY took"]:
        with pytest.raises(duckdb.Error, match='column "took": Float16 is not a type n6k-fusion supports'):
            run_within(client, sql)


def test_unreadable_column_is_counted_and_its_nulls_found(
    database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    """No text holds it, so it cannot be read at all: what is and is not NULL is still told right."""
    opaque = pa.opaque(pa.int64(), "thing", "vendor")
    held = pa.table({"id": [1, 2, 3], "u": pa.array([1, None, 2], pa.int64()).cast(opaque)})
    database.table("t", lambda: held)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    assert run_within(client, "SELECT count(u), count(*) FROM db.t") == [(2, 3)]
    assert run_within(client, "SELECT id FROM db.t WHERE u IS NULL") == [(2,)]
    assert run_within(client, "SELECT id FROM db.t WHERE u IS NOT NULL ORDER BY id") == [(1,), (3,)]
    for sql in ["SELECT u FROM db.t", "SELECT u::VARCHAR FROM db.t"]:
        with pytest.raises(duckdb.Error, match='column "u": arrow.opaque is not a type n6k-fusion supports'):
            run_within(client, sql)


WIDER = {
    "n = id": [1, 2],
    "n = 1::BIGINT": [1],
    "n = -1": [],
    "n > id - 1": [1, 2],
}


@pytest.mark.parametrize("where", WIDER)
def test_signed_beside_unsigned(database: PythonDatabase, server: Server, host: str, where: str) -> None:
    """No type of 64 bits holds both: the client compares them as a `HUGEINT`."""
    database.table("t", lambda: pa.table({"id": [1, 2], "n": pa.array([1, 2], pa.uint64())}))
    server.add("d", database)
    found = run_within(connect(host, "ann/1"), f"SELECT id FROM d.t WHERE {where} ORDER BY id")
    assert found == [(id,) for id in WIDER[where]]


def test_hugeint_is_returned(database: PythonDatabase, server: Server, host: str) -> None:
    database.table("t", lambda: pa.table({"n": pa.array([2**64 - 1, None], pa.uint64())}))
    server.add("d", database)
    found = run_within(connect(host, "ann/1"), "SELECT n::HUGEINT, typeof(n::HUGEINT) FROM d.t")
    assert found == [(2**64 - 1, "HUGEINT"), (None, "HUGEINT")]
