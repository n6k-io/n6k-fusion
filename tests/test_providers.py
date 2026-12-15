"""Each kind of provider, from DuckDB to its rows and back. What they must do alike is tested in Rust:
`crates/testing/src/contract.rs`."""

from collections.abc import Callable

import duckdb
import pytest
from helpers import run_within
from n6k_fusion import Server
from providers import Provider, Row

ROWS: list[Row] = [(1, "ann", 1.0, "x"), (2, "bob", 2.0, "y"), (3, "cy", 3.0, "x"), (4, "dee", 10.0, "y")]
Attach = Callable[..., duckdb.DuckDBPyConnection]


@pytest.fixture
def attach(provider: Provider, server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> Attach:
    def attach(rows: list[Row] = ROWS, **grants: bool | str) -> duckdb.DuckDBPyConnection:
        server.add("d", provider.make(rows, {"main.items": grants}))
        client.execute(f"ATTACH 'n6k://{server_url}' AS d (TYPE n6k)")
        return client

    return attach


def test_reads_and_writes(attach: Attach, provider: Provider) -> None:
    client = attach(select=True, insert=True, update=True, delete=True)
    assert run_within(client, "SELECT * FROM d.main.items ORDER BY id") == ROWS
    assert run_within(client, "INSERT INTO d.main.items VALUES (5, 'eve', 5.0, 'x'), (6, NULL, NULL, NULL)") == [(2,)]
    assert run_within(client, "UPDATE d.main.items SET price = price + 1, name = 'q' WHERE cat = 'y'") == [(2,)]
    assert run_within(client, "DELETE FROM d.main.items WHERE id IN (1, 3)") == [(2,)]
    assert provider.stored() == [(2, "q", 3.0, "y"), (4, "q", 11.0, "y"), (5, "eve", 5.0, "x"), (6, None, None, None)]


def test_grants_apply(attach: Attach, provider: Provider) -> None:
    client = attach(select="id < 4", insert="cat = 'x'", update="cat = 'x'")
    tables = run_within(client, "SELECT table_name FROM duckdb_tables() WHERE database_name = 'd'")
    assert tables == [("items",)]
    assert run_within(client, "SELECT count(*), sum(price) FROM d.main.items") == [(3, 6.0)]
    assert run_within(client, "UPDATE d.main.items SET price = 0") == [(2,)]
    with pytest.raises(duckdb.Error, match="insert policy"):
        run_within(client, "INSERT INTO d.main.items VALUES (5, 'e', 1, 'y')")
    with pytest.raises(duckdb.Error):
        run_within(client, "DELETE FROM d.main.items WHERE id = 1")
    assert provider.stored() == [(1, "ann", 0.0, "x"), ROWS[1], (3, "cy", 0.0, "x"), ROWS[3]]


def test_function_only_the_client_has_sees_no_hidden_row(attach: Attach) -> None:
    client = attach([(1, "HIDDEN", 1.0, "x"), (2, "2024", 2.0, "y")], select="cat = 'y'")
    assert run_within(client, "SELECT reverse(name) FROM d.main.items") == [("4202",)]
    # strptime fails on HIDDEN.
    assert run_within(client, "SELECT id FROM d.main.items WHERE year(strptime(name, '%Y')) = 2024") == [(2,)]
