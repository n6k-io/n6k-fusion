"""Filters and joins on columns Postgres serves through a cast: DuckDB's meaning, Postgres's indexes."""

from collections.abc import Callable, Iterator

import duckdb
import psycopg
import pytest

from n6k_fusion import Server

from test_attach import run_within
from test_federation import statements  # noqa: F401  (a fixture)
from test_postgres import PG, PG_DATABASE, pg_tables, postgres  # noqa: F401  (pg_tables is a fixture)

A, B, C = (f"{c * 8}-{c * 4}-4{c * 3}-8{c * 3}-{c * 12}" for c in "abc")

SETUP = f"""
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS citext;
DROP TABLE IF EXISTS public.tasks, public.notes, public.other;
DROP TYPE IF EXISTS public.n6k_priority;
CREATE TYPE public.n6k_priority AS ENUM ('low', 'medium', 'high');
CREATE TABLE public.tasks (
    n integer, id uuid PRIMARY KEY, priority public.n6k_priority, email citext, due timestamptz,
    cost numeric(10,2), day date, hour time, seen timestamp
);
CREATE TABLE public.notes (n integer, task uuid, email citext, priority public.n6k_priority);
INSERT INTO public.tasks VALUES
    (1, '{A}', 'low', 'Ann@x', '2024-01-01 00:00+00', 1.10, '2024-01-01', '01:00', '2024-01-01 00:00'),
    (2, '{B}', 'medium', 'ann@x', '2024-01-01 00:00:00.000001+00', 2.20, '1960-01-01', '02:00', '1960-01-01 00:00'),
    (3, '{C}', 'high', 'bob@x', '2025-01-01 00:00+05', 3.30, NULL, NULL, NULL);
INSERT INTO public.notes VALUES (10, '{A}', 'ann@x', 'low'), (11, '{C}', 'bob@x', 'high'), (12, NULL, NULL, NULL);
"""


@pytest.fixture
def tasks(pg_tables: None, server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> Iterator[psycopg.Connection]:
    with psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"], autocommit=True) as conn:
        conn.execute(SETUP)  # type: ignore[arg-type]
        server.add("pg", postgres(public__tasks={"select": True}, public__notes={"select": True}))
        client.execute(f"ATTACH 'n6k://{server_url}' AS pg (TYPE n6k)")
        client.execute("SET TimeZone = 'UTC'")
        yield conn


@pytest.mark.parametrize(
    ("where", "expected"),
    [
        (f"id = '{B}'", [2]),
        (f"id = '{B.upper()}'", []),
        (f"id <> '{B}'", [1, 3]),
        (f"id IN ('{A}', '{C}')", [1, 3]),
        (f"id NOT IN ('{A}', '{C}')", [2]),
        (f"id > '{A}'", [2, 3]),
        (f"id = '{A}' OR n = 3", [1, 3]),
        (f"NOT (id = '{A}')", [2, 3]),
        ("id = 'not a uuid'", []),
        ("id LIKE 'bbbb%'", [2]),
        ("upper(id) LIKE 'CCCC%'", [3]),
        ("priority = 'high'", [3]),
        ("priority = 'nope'", []),
        ("priority > 'low'", [2]),
        ("email = 'ann@x'", [2]),
        ("email = 'Ann@x'", [1]),
        ("due = TIMESTAMPTZ '2024-01-01 00:00:00+00'", [1]),
        ("due > TIMESTAMPTZ '2024-01-01 00:00:00+00'", [2, 3]),
        ("due = TIMESTAMPTZ '2024-12-31 19:00:00+00'", [3]),
        ("seen < TIMESTAMP '1970-01-01'", [2]),
        ("seen = TIMESTAMP '2024-01-01 00:00:00'", [1]),
        ("day = DATE '1960-01-01'", [2]),
        ("hour = TIME '01:00'", [1]),
        ("hour > TIME '01:00'", [2]),
        ("cost = 2.20", [2]),
        ("cost > 1.1", [2, 3]),
        ("day IS NULL", [3]),
    ],
)
def test_filter(tasks: psycopg.Connection, client: duckdb.DuckDBPyConnection, where: str, expected: list[int]) -> None:
    """The rows DuckDB itself keeps, of the same values."""
    client.execute("CREATE TEMP TABLE copied AS SELECT * FROM pg.public.tasks")
    assert run_within(client, f"SELECT n FROM copied WHERE {where} ORDER BY n") == [(n,) for n in expected]
    assert run_within(client, f"SELECT n FROM pg.public.tasks WHERE {where} ORDER BY n") == [(n,) for n in expected]
    star = run_within(client, f"SELECT * EXCLUDE (due) FROM pg.public.tasks WHERE {where} ORDER BY n")
    assert star == run_within(client, f"SELECT * EXCLUDE (due) FROM copied WHERE {where} ORDER BY n")


JOINS = [
    ("n.task = t.id", [(1, 10), (3, 11)]),
    ("n.email = t.email", [(2, 10), (3, 11)]),
    ("n.priority = t.priority", [(1, 10), (3, 11)]),
    (f"n.task = t.id AND t.id = '{A}'", [(1, 10)]),
]


@pytest.mark.parametrize(("on", "expected"), JOINS)
def test_join(
    tasks: psycopg.Connection,
    client: duckdb.DuckDBPyConnection,
    statements: Callable[[], list[str]],
    on: str,
    expected: list[tuple[int, int]],
) -> None:
    sql = f"SELECT t.n, n.n FROM pg.public.tasks t JOIN pg.public.notes n ON {on} ORDER BY 1"
    assert run_within(client, sql) == expected
    assert [s for s in statements() if "JOIN" in s], statements()


def test_bytes_and_infinity(tasks: psycopg.Connection, server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    tasks.execute("DROP TABLE IF EXISTS public.raw; CREATE TABLE public.raw (n integer, b bytea, f float8, r real)")
    tasks.execute(r"INSERT INTO public.raw VALUES (1, '\x00ff5c27', 'Infinity', '-Infinity'), (2, 'plain', 1, 1)")
    server.add("raw", postgres(public__raw={"select": True}))
    client.execute(f"ATTACH 'n6k://{server_url}' AS raw (TYPE n6k)")
    for where in [r"b = '\x00\xFF\x5C\x27'::BLOB", "f = 'inf'::DOUBLE", "r = '-inf'::FLOAT", "f > 5", "b <> 'plain'::BLOB"]:
        assert run_within(client, f"SELECT n FROM raw.public.raw WHERE {where}") == [(1,)], where


def sent(statements: Callable[[], list[str]]) -> str:
    """The one federated query Postgres logged, as SQL."""
    [line] = [s for s in statements() if '"public"."tasks"' in s]
    return line.split(": ", 2)[2]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT n FROM pg.public.tasks WHERE id = '{id}'",
        "SELECT * FROM pg.public.tasks WHERE id = '{id}'",
        "SELECT n FROM pg.public.tasks WHERE id IN ('{id}', '{id}') AND n > 0",
        "SELECT t.n FROM pg.public.tasks t JOIN pg.public.notes n ON n.task = t.id WHERE n.n = 10",
    ],
)
def test_uuid_lookup_uses_the_index(
    tasks: psycopg.Connection, client: duckdb.DuckDBPyConnection, statements: Callable[[], list[str]], sql: str
) -> None:
    tasks.execute("INSERT INTO public.tasks (n, id) SELECT g, gen_random_uuid() FROM generate_series(100, 20000) g")
    tasks.execute("ANALYZE public.tasks, public.notes")
    client.execute("SET TimeZone = 'UTC'")
    client.execute(f"CREATE TEMP TABLE got AS {sql.format(id=A)}")
    assert run_within(client, "SELECT count(*) FROM got") == [(1,)]
    query = sent(statements)
    plan = "\n".join(row[0] for row in tasks.execute(f"EXPLAIN {query}".encode()).fetchall())
    assert "tasks_pkey" in plan, f"{query}\n{plan}"


def test_same_table_name_in_two_schemas(
    tasks: psycopg.Connection, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    tasks.execute("DROP SCHEMA IF EXISTS n6k_other CASCADE")
    tasks.execute("CREATE SCHEMA n6k_other")
    tasks.execute("CREATE TABLE n6k_other.tasks (n integer, id uuid)")
    tasks.execute("INSERT INTO n6k_other.tasks VALUES (7, %s)", [B])
    server.add("two", postgres(public__tasks={"select": True}, n6k_other__tasks={"select": True}))
    client.execute(f"ATTACH 'n6k://{server_url}' AS two (TYPE n6k)")
    sql = "SELECT a.n, b.n FROM two.public.tasks a JOIN two.n6k_other.tasks b ON a.id = b.id"
    assert run_within(client, sql) == [(2, 7)]
