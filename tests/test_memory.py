"""What a client can make the server hold. Where rows are counted is tested in Rust."""

from collections.abc import Iterator
from typing import Any

import duckdb
import pyarrow as pa
import pytest
from helpers import EVERYTHING, run_within
from n6k_fusion import CustomProvider, Functions, Server, context
from n6k_fusion.custom import Filter

MB = 1 << 20
SCHEMA = pa.schema([("id", pa.int64()), ("name", pa.string())])


@pytest.fixture
def server(database: Functions) -> Server:
    server = Server(client_memory_limit=16 * MB)
    server.add("db", database, grants=EVERYTHING)
    return server


class Batches:
    """1 MB each; counts those that were read."""

    def __init__(self, count: int) -> None:
        self.count = count
        self.read = 0
        self.seen: list[dict[str, object]] = []

    def __iter__(self) -> Iterator[pa.RecordBatch]:
        for n in range(self.count):
            self.read += 1
            self.seen.append(context())
            ids = pa.array(range(n * 1024, (n + 1) * 1024), pa.int64())
            yield pa.record_batch([ids, pa.array([f"{n:01024}"] * 1024)], schema=SCHEMA)

    def reader(self) -> pa.RecordBatchReader:
        return pa.RecordBatchReader.from_batches(SCHEMA, iter(self))


class Computed(CustomProvider):
    def __init__(self, batches: Batches) -> None:
        super().__init__()
        self.batches = batches

    def tables(self) -> dict[str, pa.Schema]:
        return {"main.t": SCHEMA}

    def scan(self, table: str, columns: list[str], filters: list[Filter]) -> pa.RecordBatchReader:
        return self.batches.reader()


@pytest.mark.parametrize("kind", ["functions", "subclass"])
def test_reader_is_read_only_to_the_limit(
    server: Server, database: Functions, server_url: str, client: duckdb.DuckDBPyConnection, kind: str
) -> None:
    small, large = Batches(4), Batches(1000)
    if kind == "functions":
        database.table("main.small", small.reader, arrow_schema=SCHEMA)
        database.table("main.large", large.reader, arrow_schema=SCHEMA)
        client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
        names = "db.main.small", "db.main.large"
    else:
        server.add("small", Computed(small), grants=EVERYTHING)
        server.add("large", Computed(large), grants=EVERYTHING)
        client.execute(f"ATTACH 'n6k://{server_url}' AS small (TYPE n6k)")
        client.execute(f"ATTACH 'n6k://{server_url}' AS large (TYPE n6k)")
        names = "small.main.t", "large.main.t"
    assert run_within(client, f"SELECT count(*), max(id) FROM {names[0]}") == [(4096, 4095)]
    assert small.seen == [{}] * 4
    with pytest.raises(duckdb.Error, match="16 MB"):
        run_within(client, f"SELECT id, name FROM {names[1]}")
    assert large.read < 32
    assert run_within(client, f"SELECT count(*) FROM {names[0]}") == [(4096,)]


def test_insert_over_the_limit_saves_nothing(
    database: Functions, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    saved: list[pa.Table] = []
    database.table("main.t", SCHEMA.empty_table, on_insert=saved.append)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    sql = "INSERT INTO db.main.t SELECT i, repeat('n', 1000) FROM range({}) t(i)"
    with pytest.raises(duckdb.Error, match="16 MB"):
        run_within(client, sql.format(64_000), 60)
    assert saved == []
    assert run_within(client, sql.format(4_000), 60) == [(4_000,)]
    assert [rows.num_rows for rows in saved] == [4_000]


@pytest.mark.parametrize("limits", [{"memory_limit": 0}, {"client_memory_limit": -1}], ids=str)
def test_limit_that_is_not_positive_is_refused(limits: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="positive"):
        Server(**limits)
