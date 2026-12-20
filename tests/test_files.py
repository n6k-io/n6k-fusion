from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from helpers import EVERYTHING, connect, run_within, wait_until_open
from n6k_fusion import Files, Server
from n6k_fusion.files import FileTable

MB = 1 << 20
OWN = {"main.events": {"select": "tenant = $tenant"}}
Serve = Callable[..., Callable[..., list[tuple[object, ...]]]]


def write(path: Path, **columns: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table(columns), path)


@pytest.fixture
def serve(server: Server, host: str) -> Serve:
    """Serves ``main.events`` as ``d``, and gives a function that queries it as a tenant."""

    def serve(path: Path | str | FileTable, grants: dict[str, dict[str, Any]] = EVERYTHING) -> Callable[..., Any]:
        server.add("d", Files({"main.events": path}, grants=grants))

        def ask(sql: str, tenant: int = 1) -> list[tuple[object, ...]]:
            client = connect(host, f"ann/{tenant}")
            try:
                return run_within(client, sql)
            finally:
                client.close()

        return ask

    return serve


def test_each_tenant_reads_its_own_rows(tmp_path: Path, serve: Serve) -> None:
    write(tmp_path / "a.parquet", id=[1, 2], tenant=[1, 2])
    write(tmp_path / "b.parquet", id=[3, 4], tenant=[2, 1])
    ask = serve(tmp_path / "*.parquet", OWN)
    assert ask("SELECT id FROM d.main.events ORDER BY id", 1) == [(1,), (4,)]
    assert ask("SELECT id FROM d.main.events ORDER BY id", 2) == [(2,), (3,)]
    assert ask("SELECT count(*) FROM d.main.events WHERE id > 1", 1) == [(1,)]


@pytest.mark.parametrize("path", ["", "*.parquet"], ids=["directory", "glob"])
def test_partition_of_another_tenant_is_not_opened(tmp_path: Path, serve: Serve, path: str) -> None:
    write(tmp_path / "tenant=1" / "a.parquet", id=[1, 2])
    write(tmp_path / "tenant=2" / "a.parquet", id=[3])
    ask = serve(f"{tmp_path}/{path}", OWN)
    assert ask("SELECT * FROM d.main.events", 2) == [(3, "2")]
    (tmp_path / "tenant=2" / "a.parquet").write_bytes(b"not parquet")
    assert ask("SELECT * FROM d.main.events ORDER BY id", 1) == [(1, "1"), (2, "1")]
    with pytest.raises(duckdb.Error):
        ask("SELECT * FROM d.main.events", 2)


def test_csv_columns_are_served_as_the_types_given(tmp_path: Path, serve: Serve) -> None:
    (tmp_path / "a.csv").write_text("year,target,tenant\n2026,100,1\n")
    ask = serve({"path": tmp_path / "a.csv", "columns": {"year": "INTEGER"}})
    assert ask("SELECT typeof(year), typeof(target) FROM d.main.events") == [("INTEGER", "BIGINT")]
    assert ask("SELECT year, target FROM d.main.events") == [(2026, 100)]


def test_new_file_is_read(tmp_path: Path, serve: Serve) -> None:
    write(tmp_path / "a.parquet", id=[1])
    ask = serve(tmp_path / "*.parquet")
    assert ask("SELECT count(*) FROM d.main.events") == [(1,)]
    write(tmp_path / "b.parquet", id=[2])
    assert ask("SELECT id FROM d.main.events ORDER BY id") == [(1,), (2,)]


def test_limit(tmp_path: Path, serve: Serve) -> None:
    write(tmp_path / "a.parquet", id=list(range(100)))
    ask = serve(tmp_path / "a.parquet")
    assert ask("SELECT id FROM d.main.events WHERE id >= 10 LIMIT 3 OFFSET 2") == [(12,), (13,), (14,)]


@pytest.mark.parametrize("grants", [{"main.events": {"select": True}}, EVERYTHING], ids=["select", "everything"])
def test_write_is_refused(tmp_path: Path, serve: Serve, grants: dict[str, dict[str, Any]]) -> None:
    write(tmp_path / "a.parquet", id=[1])
    ask = serve(tmp_path / "*.parquet", grants)
    with pytest.raises(duckdb.Error, match="does not have 'insert' permission"):
        ask("INSERT INTO d.main.events VALUES (2)")
    assert ask("SELECT * FROM d.main.events") == [(1,)]


@pytest.mark.parametrize(
    "path, message",
    [("*.parquet", "no files"), ("*.orc", "are not served"), ("gs://bucket/*.parquet", "not gs://")],
)
def test_bad_path_fails_at_opening(tmp_path: Path, server: Server, path: str, message: str) -> None:
    path = path if "://" in path else f"{tmp_path}/{path}"
    with pytest.raises(ValueError, match=f"main.events.*{message}"):
        server.add("d", Files({"main.events": path}, grants=EVERYTHING))
        wait_until_open(server)


def test_unsupported_column_is_not_read(tmp_path: Path, serve: Serve) -> None:
    opaque = pa.opaque(pa.int64(), "thing", "vendor")
    write(tmp_path / "a.parquet", id=[1], tenant=[1], odd=pa.array([1], pa.int64()).cast(opaque))
    ask = serve(tmp_path / "a.parquet", OWN)
    assert ask("SELECT id FROM d.main.events WHERE odd IS NOT NULL") == [(1,)]
    for sql in ["SELECT odd FROM d.main.events", "SELECT odd::VARCHAR FROM d.main.events"]:
        with pytest.raises(duckdb.Error, match='column "odd": arrow.opaque is not a type n6k-fusion supports'):
            ask(sql)


def test_parquet_types(tmp_path: Path, serve: Serve) -> None:
    write(
        tmp_path / "a.parquet",
        id=[1, 2],
        half=pa.array([1.5, None], pa.float16()),
        wide=pa.array([Decimal("1" * 45 + ".5"), None], pa.decimal256(50, 1)),
        pairs=pa.array([[("k", 1)], None], pa.map_(pa.string(), pa.int64())),
    )
    ask = serve(tmp_path / "a.parquet")
    found = ask("SELECT typeof(half), half, typeof(wide), wide, typeof(pairs), pairs FROM d.main.events ORDER BY id")
    assert found == [
        ("FLOAT", 1.5, "VARCHAR", "1" * 45 + ".5", "MAP(VARCHAR, BIGINT)", {"k": 1}),
        ("FLOAT", None, "VARCHAR", None, "MAP(VARCHAR, BIGINT)", None),
    ]
    assert ask("SELECT id FROM d.main.events WHERE half = 1.5") == [(1,)]


def test_value_that_does_not_fit_is_an_error_only_where_it_is_seen(tmp_path: Path, serve: Serve) -> None:
    """Microseconds is what a client is served of a moment with a timezone."""
    at = pa.array([1000, 1], pa.timestamp("ns", "America/New_York"))
    name = pa.array(["a", "b"], pa.large_string()).dictionary_encode()
    write(tmp_path / "a.parquet", id=[1, 2], tenant=[1, 2], moment=at, name=name)
    ask = serve(tmp_path / "a.parquet", OWN)
    assert ask("SELECT epoch_us(moment), name FROM d.main.events WHERE name = 'a'", 1) == [(1, "a")]
    assert ask("SELECT id FROM d.main.events WHERE moment > TIMESTAMPTZ '1969-01-01 00:00:00+00'", 1) == [(1,)]
    assert ask("SELECT name FROM d.main.events", 2) == [("b",)]
    with pytest.raises(duckdb.Error, match='column "moment": a value does not fit exactly'):
        ask("SELECT epoch_us(moment) FROM d.main.events", 2)


def test_table_over_the_memory_limit_streams(tmp_path: Path, web: Any) -> None:
    small = Server(client_memory_limit=4 * MB)
    for n in range(16):
        write(tmp_path / f"{n}.parquet", id=list(range(1024)), name=[f"{n}-{i}-{'x' * 1000}" for i in range(1024)])
    small.add("d", Files({"main.events": f"{tmp_path}/"}, grants=EVERYTHING))
    n = next(web.numbers)
    web.servers[n] = small
    try:
        client = connect(f"127.0.0.1:{web.port}/{n}", "ann/1")
        found = run_within(client, "SELECT count(*), sum(length(reverse(name))) > 16000000 FROM d.main.events", 60)
        assert found == [(16 * 1024, True)]
        client.close()
    finally:
        del web.servers[n]


def test_local_files_are_blocked(tmp_path: Path, server: Server) -> None:
    write(tmp_path / "e.parquet", tenant=[1])
    with pytest.raises(ValueError, match="main.events.*local files are blocked"):
        server.add("d", Files({"main.events": tmp_path / "e.parquet"}, grants=EVERYTHING, block_local_files=True))
        wait_until_open(server)


def test_blocked_networks_are_not_reached(server: Server) -> None:
    files = Files({"main.events": "http://127.0.0.1:1/e.parquet"}, grants=EVERYTHING, block_networks=["127.0.0.0/8"])
    with pytest.raises(ValueError, match="main.events.*blocked network"):
        server.add("d", files)
        wait_until_open(server)


def test_dropbox_credentials_come_from_env_when_given(server: Server) -> None:
    files = Files({"main.events": "dropbox:///e.parquet"}, grants=EVERYTHING, env={})
    with pytest.raises(ValueError, match="main.events.*there are no Dropbox credentials"):
        server.add("d", files)
        wait_until_open(server)
