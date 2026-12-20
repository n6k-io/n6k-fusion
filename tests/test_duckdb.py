"""A DuckDB database held by the server: each of its catalogs served on its own, read and written there."""

from pathlib import Path

import duckdb
import pytest
from helpers import EVERYTHING, run_within
from n6k_fusion import DuckDB, Server


def test_catalogs_of_one_duckdb_are_read_and_written(
    tmp_path: Path, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    boot = tmp_path / "boot.sql"
    boot.write_text(
        "CREATE TABLE main.items (id BIGINT PRIMARY KEY, name VARCHAR);"
        "INSERT INTO main.items VALUES (1, 'it''s'), (2, 'b');"
        "ATTACH ':memory:' AS other;"
        "CREATE TABLE other.main.things (x INTEGER);"
        "INSERT INTO other.main.things VALUES (5);"
    )
    db = DuckDB(sql=boot)
    server.add("a", db.provider(grants=EVERYTHING))
    server.add("b", db.provider("other", grants=EVERYTHING))
    client.execute(f"ATTACH 'n6k://{server_url}' AS a (TYPE n6k, catalog 'a')")
    client.execute(f"ATTACH 'n6k://{server_url}' AS b (TYPE n6k, catalog 'b')")
    assert run_within(client, "SELECT id FROM a.main.items WHERE name = 'it''s'") == [(1,)]
    assert run_within(client, "SELECT x FROM b.main.things") == [(5,)]
    assert run_within(client, "INSERT INTO b.main.things VALUES (6)") == [(1,)]
    assert run_within(client, "UPDATE a.main.items SET name = 'c' WHERE id = 2") == [(1,)]
    assert run_within(client, "SELECT x FROM b.main.things ORDER BY x") == [(5,), (6,)]
    assert run_within(client, "SELECT id, name FROM a.main.items ORDER BY id") == [(1, "it's"), (2, "c")]
    assert run_within(client, "SELECT count(*) FROM a.main.items") == [(2,)]


async def test_a_catalog_it_lacks_is_said(server: Server) -> None:
    server.add("a", DuckDB().provider("nope", grants=EVERYTHING))
    with pytest.raises(ValueError, match='it has no catalog "nope"'):
        await server.wait_until_open()


TYPES = {
    "uuid": ("UUID", "'4b3c0a52-2f0e-4c5a-9a53-3b1f0c3d5e6f'::UUID"),
    "hugeint": ("HUGEINT", "170141183460469231731687303715884105727::HUGEINT"),
    "uhugeint": ("UHUGEINT", "340282366920938463463374607431768211455::UHUGEINT"),
    "bignum": ("BIGNUM", "123456789012345678901234567890123456789012345::BIGNUM"),
    "bit": ("BIT", "'10110'::BIT"),
    "timetz": ("TIMETZ", "'12:34:56+02'::TIMETZ"),
    "date": ("DATE", "DATE '2026-01-02'"),
    "timestamp": ("TIMESTAMP", "TIMESTAMP '2026-01-02 03:04:05'"),
    "decimal": ("DECIMAL(10,2)", "12.34::DECIMAL(10,2)"),
    "list": ("INTEGER[]", "[1, 2]"),
    "struct": ("STRUCT(a INTEGER)", "{'a': 1}"),
    "interval": ("INTERVAL", "INTERVAL 3 DAY"),
    "blob": ("BLOB", "'\\x01'::BLOB"),
}


@pytest.mark.parametrize("name", TYPES)
def test_each_type_is_written_and_read_back(
    tmp_path: Path, server: Server, server_url: str, client: duckdb.DuckDBPyConnection, name: str
) -> None:
    of, value = TYPES[name]
    boot = tmp_path / "boot.sql"
    boot.write_text(f"CREATE TABLE t (v {of});")
    server.add("a", DuckDB(sql=boot).provider(grants=EVERYTHING))
    client.execute(f"ATTACH 'n6k://{server_url}' AS a (TYPE n6k, catalog 'a')")
    assert run_within(client, f"INSERT INTO a.main.t VALUES ({value})") == [(1,)]
    assert run_within(client, f"SELECT v = {value} FROM a.main.t") == [(True,)]


def test_lockdown_comes_after_sql(
    tmp_path: Path, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    outside = tmp_path / "outside.csv"
    outside.write_text("a\n1\n")
    boot = tmp_path / "boot.sql"
    boot.write_text(f"CREATE TABLE booted AS SELECT * FROM read_csv('{outside}');")
    server.add("a", DuckDB(sql=boot, lockdown=True).provider(grants=EVERYTHING))
    client.execute(f"ATTACH 'n6k://{server_url}' AS a (TYPE n6k, catalog 'a')")
    assert run_within(client, "SELECT a FROM a.main.booted") == [(1,)]
