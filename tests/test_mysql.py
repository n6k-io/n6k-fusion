"""A MySQL server served through n6k-fusion."""

import duckdb
import pytest
from helpers import MYSQL_DATABASE, MYSQL_URL, run_mysql, run_within, wait_until_open
from n6k_fusion import MySQL, Server

ORDERS = f"{MYSQL_DATABASE}.orders"


def test_only_granted_rows_are_read(
    reset_mysql: None, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    server.add("my", MySQL(MYSQL_URL, tables=[ORDERS], grants={ORDERS: {"select": "tenant = 1"}}))
    client.execute(f"ATTACH 'n6k://{server_url}' AS my (TYPE n6k)")
    assert run_within(client, f"SELECT id, name FROM my.{ORDERS} ORDER BY id") == [(1, "ann"), (3, "cy")]


def test_sync_takes_up_a_new_column(reset_mysql: None, server: Server) -> None:
    provider = MySQL(MYSQL_URL, tables=[ORDERS], grants={ORDERS: {"select": True}})
    server.add("my", provider)
    wait_until_open(server)
    run_mysql(f"ALTER TABLE {ORDERS} ADD COLUMN note text")
    provider.sync()
    assert "note" in provider.describe().tables[ORDERS].columns


def test_a_write_cannot_be_granted(reset_mysql: None, server: Server) -> None:
    server.add("my", MySQL(MYSQL_URL, tables=[ORDERS], grants={ORDERS: {"select": True, "insert": True}}))
    with pytest.raises(ValueError, match="only reads MySQL"):
        wait_until_open(server)
