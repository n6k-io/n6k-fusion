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


async def test_a_catalog_it_lacks_is_said(server: Server) -> None:
    server.add("a", DuckDB().provider("nope", grants=EVERYTHING))
    with pytest.raises(ValueError, match='it has no catalog "nope"'):
        await server.wait_until_open()
