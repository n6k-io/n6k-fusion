"""Each kind of provider, from DuckDB to its rows and back. What they must do alike is tested in Rust:
`crates/testing/src/contract.rs`."""

import itertools
from collections.abc import Callable

import duckdb
import helpers
import pytest
from helpers import connect, run_within
from n6k_fusion import Server
from providers import Provider, Row

ROWS: list[Row] = [(1, "ann", 1.0, "x"), (2, "bob", 2.0, "y"), (3, "cy", 3.0, "x"), (4, "dee", 10.0, "y")]
Attach = Callable[..., duckdb.DuckDBPyConnection]


@pytest.fixture
def attach(provider: Provider, server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> Attach:
    def attach(rows: list[Row] = ROWS, **grants: bool | str) -> duckdb.DuckDBPyConnection:
        provided = provider.make(rows)
        provided.set_grants({"main.items": grants})
        server.add("d", provided)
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


OPEN: list[Row] = [(1, "a", 5.0, "open"), (2, "b", 6.0, "closed")]


@pytest.mark.parametrize("provider", ["functions"], indirect=True)
@pytest.mark.parametrize(
    "update, closes, reopens, frees",
    [
        ({"using": "cat = 'open'", "check": "price > 0"}, True, False, False),
        ({"using": "cat = 'open'"}, False, False, True),
        ({"check": "price > 0"}, True, True, False),
        ("cat = 'open'", False, False, True),
    ],
    ids=["both", "using", "check", "string"],
)
def test_update_grant_in_parts(
    provider: Provider,
    server: Server,
    host: str,
    update: bool | str | dict[str, bool | str],
    closes: bool,
    reopens: bool,
    frees: bool,
) -> None:
    def allowed(sql: str) -> bool:
        server_name = f"d{next(names)}"
        provided = provider.make(OPEN)
        provided.set_grants({"main.items": {"select": True, "update": update}})
        server.add(server_name, provided)
        client = helpers.client()
        client.execute(f"ATTACH 'n6k://{host}' AS d (TYPE n6k, catalog '{server_name}')")
        try:
            return run_within(client, sql) == [(1,)]
        except duckdb.Error as error:
            assert "update policy" in str(error)
            return False
        finally:
            client.close()

    names = itertools.count()
    assert allowed("UPDATE d.main.items SET cat = 'closed' WHERE id = 1") is closes
    assert allowed("UPDATE d.main.items SET cat = 'open' WHERE id = 2") is reopens
    assert allowed("UPDATE d.main.items SET price = 0 WHERE id = 1") is frees


@pytest.mark.parametrize("provider", ["functions"], indirect=True)
def test_insert_check(provider: Provider, server: Server, host: str) -> None:
    provided = provider.make([])
    provided.set_grants({"main.items": {"select": True, "insert": {"check": "price > 0"}}})
    server.add("d", provided)
    client = connect(host, "ann/1")
    with pytest.raises(duckdb.Error, match="insert policy"):
        run_within(client, "INSERT INTO d.main.items VALUES (1, 'a', 0, 'x')")
    run_within(client, "INSERT INTO d.main.items VALUES (1, 'a', 1, 'x')")
    assert provider.stored() == [(1, "a", 1.0, "x")]
