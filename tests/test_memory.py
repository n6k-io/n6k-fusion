"""What a client can make the server hold. Where rows are counted is tested in Rust."""

import gc
from collections.abc import Iterator
from typing import Any

import duckdb
import pyarrow as pa
import pytest
from helpers import EVERYTHING, Web, run_within
from n6k_fusion import (
    CustomProvider,
    Limiter,
    LimitReached,
    Limits,
    PythonDatabase,
    Rows,
    Server,
    context,
)
from n6k_fusion.custom import Filter

MB = 1 << 20
SCHEMA = pa.schema([("id", pa.int64()), ("name", pa.string())])


@pytest.fixture
def server(database: PythonDatabase) -> Server:
    server = Server(client_memory_limit=16 * MB)
    server.add("db", database)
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
        super().__init__(grants=EVERYTHING)
        self.batches = batches

    def tables(self) -> dict[str, pa.Schema]:
        return {"main.t": SCHEMA}

    def scan(self, table: str, columns: list[str], filters: list[Filter]) -> pa.RecordBatchReader:
        return self.batches.reader()


@pytest.mark.parametrize("kind", ["functions", "subclass"])
def test_reader_is_read_only_to_the_limit(
    server: Server, database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection, kind: str
) -> None:
    small, large = Batches(4), Batches(1000)
    if kind == "functions":
        database.table("main.small", small.reader, returns=SCHEMA)
        database.table("main.large", large.reader, returns=SCHEMA)
        client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
        names = "db.main.small", "db.main.large"
    else:
        server.add("small", Computed(small))
        server.add("large", Computed(large))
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
    database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    saved: list[Rows] = []
    database.table("main.t", SCHEMA.empty_table, on_insert=saved.append)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    sql = "INSERT INTO db.main.t SELECT i, repeat('n', 1000) FROM range({}) t(i)"
    with pytest.raises(duckdb.Error, match="16 MB"):
        run_within(client, sql.format(64_000))
    assert saved == []
    assert run_within(client, sql.format(4_000)) == [(4_000,)]
    assert [len(rows) for rows in saved] == [4_000]


@pytest.mark.parametrize("limits", [{"memory_limit": 0}, {"client_memory_limit": -1}], ids=str)
def test_limit_that_is_not_positive_is_refused(limits: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="positive"):
        Server(**limits)


async def test_servers_share_a_limiter() -> None:
    limiter = Limiter(limits=Limits(memory=16 * MB), per_connection=Limits(memory=64 * MB))
    servers = [Server(limiter=limiter), Server(limiter=limiter)]
    for server in servers:
        server.add("small", Computed(Batches(4)))
        server.add("large", Computed(Batches(14)))
        await server.wait_until_open()
    small, large = (f"SELECT id, name FROM {name}.main.t" for name in ("small", "large"))
    async with servers[0].session() as one, servers[1].session(autocommit=True) as two:
        held = await one.query(small)
        with pytest.raises(LimitReached, match="16 MB"):
            await two.query(large)
        assert len(held) == 4 * 1024
        del held
        await one.rollback()
        assert len(await two.query(small)) == 4 * 1024
    gc.collect()
    assert limiter._core.memory_used == 0


@pytest.mark.parametrize("is_async", [False, True])
def test_function_is_stopped_by_a_limiter(web: Web, client: duckdb.DuckDBPyConnection, is_async: bool) -> None:
    database = PythonDatabase()

    def blocking() -> pa.Table:
        return pa.table({"id": range(16_384), "name": ["n" * 1024] * 16_384}, schema=SCHEMA)

    async def on_loop() -> pa.Table:
        return blocking()

    database.rpc("main.f", on_loop if is_async else blocking, returns=SCHEMA)
    server = Server(limiter=Limiter(limits=Limits(memory=8 * MB)))
    server.add("db", database)
    web.servers[n := next(web.numbers)] = server
    client.execute(f"ATTACH 'n6k://127.0.0.1:{web.port}/{n}' AS db (TYPE n6k)")
    with pytest.raises(duckdb.IOException, match="8 MB of memory all servers"):
        run_within(client, "SELECT count(*) FROM db.main.f()")
    del web.servers[n]


@pytest.mark.parametrize("own", [{}, {"client_memory_limit": 64 * MB}, {"client_memory_limit": 4 * MB}], ids=str)
async def test_smallest_limit_of_a_connection_holds(own: dict[str, int]) -> None:
    server = Server(limiter=Limiter(per_connection=Limits(memory=8 * MB)), **own)  # type: ignore[arg-type]
    server.add("db", Computed(Batches(100)))
    await server.wait_until_open()
    async with server.session() as session:
        with pytest.raises(ValueError, match=f"{min(8, own.get('client_memory_limit', 8 * MB) // MB)} MB"):
            await session.query("SELECT id, name FROM db.main.t")


@pytest.mark.parametrize("limits", [{"memory": 0}, {"query_cores": 0}, {"memory": -1}], ids=str)
def test_limits_are_positive(limits: dict[str, int]) -> None:
    with pytest.raises(ValueError, match="positive"):
        Limits(**limits)


def test_query_cores_are_of_a_connection() -> None:
    Limiter(per_connection=Limits(query_cores=1))
    with pytest.raises(ValueError, match="per_connection"):
        Limiter(limits=Limits(query_cores=1))
