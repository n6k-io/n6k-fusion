"""Writes to Postgres tables: run there, in the client's transaction, under the grants."""

from collections.abc import Callable

import duckdb
import psycopg
import pyarrow as pa
import pytest
from helpers import TYPES, PgAttach, quote_identifier, rows, run_within, settles
from n6k_fusion import PythonDatabase

USERS = {"select": True, "insert": True}


def test_insert_one(pg_attach: PgAttach, admin: psycopg.Connection) -> None:
    client = pg_attach(public__users=USERS)
    assert run_within(client, "INSERT INTO pg.public.users VALUES (4, 'dee', 2)") == [(1,)]
    assert rows(admin, "SELECT * FROM public.users WHERE id = 4") == [(4, "dee", 2)]
    assert settles(admin)


def test_insert_many(pg_attach: PgAttach, admin: psycopg.Connection, statements: Callable[[], list[str]]) -> None:
    client = pg_attach(public__users=USERS)
    sql = "INSERT INTO pg.public.users SELECT 100 + i, 'u' || i, CASE WHEN i % 3 = 0 THEN NULL ELSE i END FROM range(50000) t(i)"
    assert run_within(client, sql, 60) == [(50000,)]
    got = rows(admin, "SELECT count(*), sum(id), count(tenant), max(name) FROM public.users WHERE id >= 100")
    assert got == [(50000, sum(range(100, 50100)), 33333, "u9999")]
    assert len([s for s in statements() if "INSERT INTO" in s and "execute" in s]) == 1


def test_insert_nothing(pg_attach: PgAttach, admin: psycopg.Connection) -> None:
    client = pg_attach(public__users=USERS)
    assert run_within(client, "INSERT INTO pg.public.users SELECT 1, 'x', 1 WHERE false") == [(0,)]
    assert rows(admin, "SELECT count(*) FROM public.users") == [(3,)]


def test_omitted_columns_take_defaults(pg_attach: PgAttach, admin: psycopg.Connection) -> None:
    client = pg_attach(public__log=USERS)
    run_within(client, "INSERT INTO pg.public.log (note) VALUES ('a'), ('b'), ('c')")
    got = rows(admin, "SELECT id, note, tenant, at IS NOT NULL FROM public.log ORDER BY id")
    assert got == [(1, "a", 1, True), (2, "b", 1, True), (3, "c", 1, True)]


def test_every_type(typed: psycopg.Connection, pg_attach: PgAttach, admin: psycopg.Connection) -> None:
    """The table of every type, read by the client and written back."""
    admin.execute("CREATE TABLE public.twin (LIKE public.types)")
    client = pg_attach(public__types={"select": True}, public__twin=USERS)
    client.execute("CREATE TEMP TABLE copied AS SELECT * FROM pg.public.types")
    assert run_within(client, "INSERT INTO pg.public.twin SELECT * FROM copied") == [(2,)]
    for name in TYPES:
        column = f"{quote_identifier(name)}::text"
        assert rows(admin, f"SELECT {column} FROM public.twin ORDER BY n") == rows(
            admin, f"SELECT {column} FROM public.types ORDER BY n"
        ), name


def test_every_type_of_list(pg_attach: PgAttach, admin: psycopg.Connection) -> None:
    admin.execute("CREATE TABLE public.twin (n integer, i integer[], t text[], d numeric(6,2)[], z timestamptz[])")
    client = pg_attach(public__twin=USERS)
    client.execute("SET TimeZone = 'UTC'")
    run_within(
        client,
        """
        INSERT INTO pg.public.twin VALUES
            (1, [3, NULL, 1], ['a,b', '"q"', '', NULL, 'NULL'], [1.25, -0.5], [TIMESTAMPTZ '2024-01-01 00:00+00']),
            (2, [], [], [], []),
            (3, NULL, NULL, NULL, NULL),
            (4, [7], ['\\'], [0], NULL)
    """,
    )
    got = rows(
        admin, "SELECT n, i, t, d::text, z = ARRAY['2024-01-01 00:00+00'::timestamptz] FROM public.twin ORDER BY n"
    )
    assert got == [
        (1, [3, None, 1], ["a,b", '"q"', "", None, "NULL"], "{1.25,-0.50}", True),
        (2, [], [], "{}", False),
        (3, None, None, None, None),
        (4, [7], ["\\"], "{0.00}", None),
    ]


MOMENTS = ["infinity", "-infinity", "0001-01-01", "1969-12-31", "9999-12-31"]


def test_extreme_moments(pg_attach: PgAttach, admin: psycopg.Connection) -> None:
    admin.execute("CREATE TABLE public.twin (n integer, d date, t timestamp, z timestamptz)")
    client = pg_attach(public__twin=USERS)
    client.execute("SET TimeZone = 'UTC'")
    values = ", ".join(f"({i}, '{m}'::DATE, '{m}'::TIMESTAMP, '{m}'::TIMESTAMPTZ)" for i, m in enumerate(MOMENTS))
    run_within(client, f"INSERT INTO pg.public.twin VALUES {values}")
    admin.execute("SET TimeZone = 'UTC'")
    checks = " UNION ALL ".join(
        f"SELECT n, d = '{m}'::date AND t = '{m}'::timestamp AND z = '{m}'::timestamptz FROM public.twin WHERE n = {i}"
        for i, m in enumerate(MOMENTS)
    )
    assert rows(admin, f"{checks} ORDER BY 1") == [(i, True) for i in range(len(MOMENTS))]


def test_visible_to_its_own_transaction_only(pg_attach: PgAttach, admin: psycopg.Connection) -> None:
    client = pg_attach(public__users=USERS)
    count = "SELECT count(*) FROM pg.public.users"
    client.execute("BEGIN")
    run_within(client, "INSERT INTO pg.public.users VALUES (4, 'dee', 1)")
    assert run_within(client, count) == [(4,)]
    assert rows(admin, "SELECT count(*) FROM public.users") == [(3,)]
    run_within(client, "COMMIT")
    assert rows(admin, "SELECT count(*) FROM public.users") == [(4,)]


@pytest.mark.parametrize("end", ["ROLLBACK", None])
def test_gone_unless_committed(pg_attach: PgAttach, admin: psycopg.Connection, end: str | None) -> None:
    client = pg_attach(public__users=USERS)
    client.execute("BEGIN")
    run_within(client, "INSERT INTO pg.public.users VALUES (4, 'dee', 1)")
    if end:
        run_within(client, end)
    else:
        client.close()
    assert settles(admin)
    assert rows(admin, "SELECT count(*) FROM public.users") == [(3,)]


def test_error_rolls_back_the_transaction(pg_attach: PgAttach, admin: psycopg.Connection) -> None:
    client = pg_attach(public__users=USERS)
    client.execute("BEGIN")
    run_within(client, "INSERT INTO pg.public.users VALUES (4, 'dee', 1)")
    with pytest.raises(duckdb.ConstraintException, match="users_pkey"):
        run_within(client, "INSERT INTO pg.public.users VALUES (1, 'again', 1)")
    assert settles(admin)
    assert rows(admin, "SELECT count(*) FROM public.users") == [(3,)]


def test_too_long_is_an_error_not_cut(pg_attach: PgAttach, admin: psycopg.Connection) -> None:
    client = pg_attach(public__log=USERS)
    with pytest.raises(duckdb.Error, match="too long"):
        run_within(client, "INSERT INTO pg.public.log (short) VALUES ('four')")
    assert rows(admin, "SELECT count(*) FROM public.log") == [(0,)]


def test_one_statement_for_its_constraints(pg_attach: PgAttach, admin: psycopg.Connection) -> None:
    """A row may refer to one later in the same INSERT."""
    admin.execute("CREATE TABLE public.child (id bigint PRIMARY KEY, parent bigint REFERENCES public.child)")
    client = pg_attach(public__child=USERS)
    run_within(
        client, "INSERT INTO pg.public.child SELECT i, CASE WHEN i < 29999 THEN i + 1 END FROM range(30000) t(i)", 60
    )
    assert rows(admin, "SELECT count(*) FROM public.child") == [(30000,)]


POLICY = {"select": True, "insert": "tenant = 1"}


@pytest.mark.parametrize(
    "insert",
    [
        "(note, tenant) VALUES ('x', 2)",
        "(note, tenant) VALUES ('x', NULL)",
        "(note, tenant) VALUES ('ok', 1), ('x', 2), ('ok', 1)",
        "(note) VALUES ('steal')",
    ],
    ids=["breaks it", "null", "one of three", "by a trigger"],
)
def test_policy_refuses(pg_attach: PgAttach, admin: psycopg.Connection, insert: str) -> None:
    client = pg_attach(public__log=POLICY)
    with pytest.raises(duckdb.Error, match="insert policy"):
        run_within(client, f"INSERT INTO pg.public.log {insert}")
    assert rows(admin, "SELECT count(*) FROM public.log") == [(0,)]


def test_policy_sees_defaults(pg_attach: PgAttach, admin: psycopg.Connection) -> None:
    client = pg_attach(public__log=POLICY)
    assert run_within(client, "INSERT INTO pg.public.log (note) VALUES ('mine'), ('too')") == [(2,)]
    admin.execute("ALTER TABLE public.log ALTER tenant SET DEFAULT 2")
    with pytest.raises(duckdb.Error, match="insert policy"):
        run_within(client, "INSERT INTO pg.public.log (note) VALUES ('theirs')")
    assert rows(admin, "SELECT note FROM public.log ORDER BY id") == [("mine",), ("too",)]


@pytest.mark.parametrize(
    ("policy", "good", "bad"),
    [
        ("citext_ = 'Ann'", "citext_) VALUES ('Ann')", "citext_) VALUES ('ann')"),
        ("enum_ > 'low'", "enum_) VALUES ('medium')", "enum_) VALUES ('high')"),
        (
            "uuid_ = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
            "uuid_) VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
            "uuid_) VALUES (NULL)",
        ),
        (
            "uuid_ LIKE 'a0%'",
            "uuid_) VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
            "uuid_) VALUES ('b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
        ),
        ("numeric_bare < 1.5", "numeric_bare) VALUES (1.25)", "numeric_bare) VALUES (1.75)"),
    ],
)
def test_policy_compares_as_served(
    typed: psycopg.Connection, pg_attach: PgAttach, admin: psycopg.Connection, policy: str, good: str, bad: str
) -> None:
    admin.execute("TRUNCATE public.types")
    client = pg_attach(public__types={"select": True, "insert": policy})
    run_within(client, f"INSERT INTO pg.public.types ({good}")
    with pytest.raises(duckdb.Error, match="insert policy"):
        run_within(client, f"INSERT INTO pg.public.types ({bad}")
    assert rows(admin, "SELECT count(*) FROM public.types") == [(1,)]


def test_own_insert_is_seen_through_another_database(
    pg_attach: PgAttach, database: PythonDatabase, server_url: str
) -> None:
    database.table("main.items", lambda: pa.table({"user_id": pa.array([4], pa.int64())}))
    client = pg_attach(public__users=USERS)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    client.execute("BEGIN")
    run_within(client, "INSERT INTO pg.public.users VALUES (4, 'dee', 1)")
    joined = run_within(client, "SELECT u.name FROM db.main.items i JOIN pg.public.users u ON i.user_id = u.id")
    run_within(client, "COMMIT")
    assert joined == [("dee",)]
