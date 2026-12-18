"""UPDATE and DELETE on Postgres tables: one statement there, on the rows the client and its grants name."""

from collections.abc import Callable

import duckdb
import psycopg
import pytest
from helpers import (
    TYPES,
    A,
    B,
    C,
    PgAttach,
    add_postgres,
    quote_identifier,
    rows,
    run_within,
    settles,
)
from n6k_fusion import Server

ALL = {"select": True, "insert": True, "update": True, "delete": True}


def test_update_one(pg_attach: PgAttach, admin: psycopg.Connection, statements: Callable[[], list[str]]) -> None:
    client = pg_attach(public__users=ALL)
    assert run_within(client, "UPDATE pg.public.users SET name = 'anna' WHERE id = 1") == [(1,)]
    assert rows(admin, "SELECT * FROM public.users ORDER BY id") == [(1, "anna", 1), (2, "bob", 2), (3, "cy", 1)]
    sent = [s for s in statements() if '"users"' in s]
    assert len(sent) == 1 and "UPDATE" in sent[0], sent
    assert settles(admin)


def test_delete_some(pg_attach: PgAttach, admin: psycopg.Connection, statements: Callable[[], list[str]]) -> None:
    client = pg_attach(public__users=ALL)
    assert run_within(client, "DELETE FROM pg.public.users WHERE tenant = 1") == [(2,)]
    assert rows(admin, "SELECT id FROM public.users") == [(2,)]
    sent = [s for s in statements() if '"users"' in s]
    assert len(sent) == 1 and "DELETE" in sent[0], sent


def test_every_row(pg_attach: PgAttach, admin: psycopg.Connection) -> None:
    client = pg_attach(public__users=ALL)
    assert run_within(client, "UPDATE pg.public.users SET tenant = 9") == [(3,)]
    assert rows(admin, "SELECT DISTINCT tenant FROM public.users") == [(9,)]
    assert run_within(client, "DELETE FROM pg.public.users") == [(3,)]
    assert run_within(client, "DELETE FROM pg.public.users") == [(0,)]


def test_new_values_from_old(pg_attach: PgAttach, admin: psycopg.Connection) -> None:
    client = pg_attach(public__orders=ALL)
    run_within(client, "UPDATE pg.public.orders SET total = total * 2 + 1, user_id = oid, oid = user_id WHERE oid = 10")
    assert rows(admin, "SELECT * FROM public.orders WHERE user_id = 10") == [(1, 10, 11.0)]


def test_without_a_primary_key(pg_attach: PgAttach, admin: psycopg.Connection) -> None:
    admin.execute(
        "CREATE TABLE public.twin (a integer, b text); INSERT INTO public.twin VALUES (1, 'x'), (1, 'x'), (2, NULL)"
    )
    client = pg_attach(public__twin=ALL)
    assert run_within(client, "UPDATE pg.public.twin SET b = 'y' WHERE a = 1") == [(2,)]
    assert run_within(client, "DELETE FROM pg.public.twin WHERE b IS NULL") == [(1,)]
    assert rows(admin, "SELECT * FROM public.twin") == [(1, "y"), (1, "y")]


def test_change_a_primary_key(pg_attach: PgAttach, admin: psycopg.Connection) -> None:
    client = pg_attach(public__users=ALL)
    assert run_within(client, "UPDATE pg.public.users SET id = 10 WHERE id = 1") == [(1,)]
    assert rows(admin, "SELECT name FROM public.users WHERE id = 10") == [("ann",)]


POSTGRES_TEXT = pytest.mark.xfail(strict=True, reason="a cast to VARCHAR gives Postgres's text of a bytea")


@pytest.mark.parametrize(
    "name",
    [pytest.param(n, marks=POSTGRES_TEXT) if n == "bytea_" else n for n in TYPES if "[]" not in TYPES[n][2]],
)
def test_set_every_type_but_lists(
    typed: psycopg.Connection, pg_attach: PgAttach, admin: psycopg.Connection, name: str
) -> None:
    """Row 2, all nulls, takes row 1's value as the client reads it; row 1 becomes null. A column of a type that is not
    supported is read and written as its text, which Postgres reads as it reads its own."""
    client = pg_attach(public__types=ALL)
    expected = rows(admin, f"SELECT {quote_identifier(name)}::text FROM public.types WHERE n = 1")
    literal = run_within(client, f"SELECT {quote_identifier(name)}::VARCHAR FROM pg.public.types WHERE n = 1")[0][0]
    sql_type = TYPES[name][2]
    value = "getvariable('v')" if sql_type == "n6k_unsupported" else f"getvariable('v')::{sql_type}"
    client.execute("SET VARIABLE v = ?", [literal])
    run_within(client, f"UPDATE pg.public.types SET {quote_identifier(name)} = {value} WHERE n = 2")
    run_within(client, f"UPDATE pg.public.types SET {quote_identifier(name)} = NULL WHERE n = 1")
    assert rows(admin, f"SELECT {quote_identifier(name)}::text FROM public.types ORDER BY n") == [(None,), expected[0]]


CONDITIONS = [
    "priority > 'low'",
    "priority <> 'high'",
    "email = 'ann@x'",
    "email = 'Ann@x'",
    f"id = '{B}'",
    f"id = '{B.upper()}'",
    f"id IN ('{A}', '{C}')",
    f"id > '{A}'",
    "id::VARCHAR LIKE 'bbbb%'",
    "due > TIMESTAMPTZ '2024-01-01 00:00:00+00'",
    "seen < TIMESTAMP '1970-01-01'",
    "day = DATE '1960-01-01'",
    "hour > TIME '01:00'",
    "cost > 1.1",
    "cost = 2.20 OR day IS NULL",
    "NOT (priority = 'high')",
]


@pytest.mark.parametrize("where", CONDITIONS)
def test_changes_the_rows_a_select_returns(
    tasks: psycopg.Connection, server: Server, server_url: str, client: duckdb.DuckDBPyConnection, where: str
) -> None:
    add_postgres(server, "all", public__tasks=ALL)
    client.execute(f"ATTACH 'n6k://{server_url}' AS \"all\" (TYPE n6k)")
    table = '"all".public.tasks'
    selected = run_within(client, f"SELECT n FROM {table} WHERE {where} ORDER BY n")
    assert run_within(client, f"UPDATE {table} SET n = n WHERE {where}") == [(len(selected),)]
    run_within(client, f"UPDATE {table} SET day = DATE '2000-02-02' WHERE {where}")
    assert tasks.execute("SELECT n FROM public.tasks WHERE day = '2000-02-02' ORDER BY n").fetchall() == selected
    kept = tasks.execute("SELECT n FROM public.tasks WHERE day IS DISTINCT FROM '2000-02-02' ORDER BY n").fetchall()
    if "day" not in where:
        run_within(client, f"DELETE FROM {table} WHERE {where}")
        assert tasks.execute("SELECT n FROM public.tasks ORDER BY n").fetchall() == kept


def test_rollback(pg_attach: PgAttach, admin: psycopg.Connection) -> None:
    client = pg_attach(public__users=ALL)
    client.execute("BEGIN")
    run_within(client, "UPDATE pg.public.users SET name = 'x'")
    run_within(client, "DELETE FROM pg.public.users WHERE id = 1")
    assert run_within(client, "SELECT * FROM pg.public.users ORDER BY id") == [(2, "x", 2), (3, "x", 1)]
    run_within(client, "ROLLBACK")
    assert rows(admin, "SELECT name FROM public.users ORDER BY id") == [("ann",), ("bob",), ("cy",)]


def test_conflict_is_an_error(pg_attach: PgAttach, admin: psycopg.Connection) -> None:
    client = pg_attach(public__users=ALL)
    client.execute("BEGIN")
    run_within(client, "SELECT * FROM pg.public.users")
    admin.execute("UPDATE public.users SET name = 'first' WHERE id = 1")
    with pytest.raises(duckdb.TransactionException, match="could not serialize"):
        run_within(client, "UPDATE pg.public.users SET name = 'second' WHERE id = 1")
    assert settles(admin)
    assert rows(admin, "SELECT name FROM public.users WHERE id = 1") == [("first",)]


@pytest.mark.parametrize("new", ["tenant = 2", "tenant = NULL", "name = 'steal'"])
def test_update_policy_checks_the_new_row(pg_attach: PgAttach, admin: psycopg.Connection, new: str) -> None:
    admin.execute("INSERT INTO public.log (note, tenant) VALUES ('a', 1), ('b', 1)")
    client = pg_attach(public__log={"select": True, "update": "tenant = 1"})
    with pytest.raises(duckdb.Error, match="update policy"):
        run_within(client, f"UPDATE pg.public.log SET {new.replace('name', 'note')}")
    assert rows(admin, "SELECT note, tenant FROM public.log ORDER BY id") == [("a", 1), ("b", 1)]


def test_index_is_used_beside_a_grant_filter(
    tasks: psycopg.Connection,
    server: Server,
    server_url: str,
    client: duckdb.DuckDBPyConnection,
    statements: Callable[[], list[str]],
) -> None:
    tasks.execute("INSERT INTO public.tasks (n, id) SELECT g, gen_random_uuid() FROM generate_series(100, 20000) g")
    tasks.execute("ANALYZE public.tasks")
    add_postgres(server, "all", public__tasks={"select": "n < 30000", "update": "n > 0"})
    client.execute(f"ATTACH 'n6k://{server_url}' AS \"all\" (TYPE n6k)")
    assert run_within(client, f"SELECT n FROM \"all\".public.tasks WHERE id = '{A}'") == [(1,)]
    assert run_within(client, f"UPDATE \"all\".public.tasks SET day = NULL WHERE id = '{A}'") == [(1,)]
    sent = [
        s.split(": ", 2)[2].removeprefix("DECLARE n6k_0 NO SCROLL CURSOR FOR ") for s in statements() if '"tasks"' in s
    ]
    assert len(sent) == 2, sent
    for query in sent:
        plan = "\n".join(row[0] for row in tasks.execute(f"EXPLAIN {query}".encode()).fetchall())
        assert "tasks_pkey" in plan, f"{query}\n{plan}"
