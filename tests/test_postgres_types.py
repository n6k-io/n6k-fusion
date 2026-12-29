"""Every Postgres column type is served, and reads as Postgres has it."""

from collections.abc import Callable
from decimal import Decimal

import duckdb
import psycopg
import pytest
from helpers import EVERYTHING, TYPES, PgAttach, Verbs, Web, add_postgres, quote_identifier, rows, run_within
from n6k_fusion import N6kRemote, Server


def in_postgres(name: str) -> str:
    """What the column's served value is, read by Postgres."""
    pg_type, _, _, cast = TYPES[name]
    if pg_type == "timestamptz":
        return f"{quote_identifier(name)} AT TIME ZONE 'UTC'"
    return quote_identifier(name) + (f"::{cast}" if cast else "")


def in_duckdb(name: str) -> str:
    """DuckDB's Python client needs pytz to return a TIMESTAMPTZ. A column of a type that is not supported is read as
    its text."""
    if TYPES[name][0] == "timestamptz":
        return f"{quote_identifier(name)} AT TIME ZONE 'UTC'"
    if TYPES[name][2] == "n6k_unsupported":
        return f"{quote_identifier(name)}::VARCHAR"
    return quote_identifier(name)


def attach(server: Server, server_url: str, client: duckdb.DuckDBPyConnection, **grants: Verbs) -> None:
    add_postgres(server, "pg", **grants)
    client.execute(f"ATTACH 'n6k://{server_url}' AS pg (TYPE n6k)")


def test_every_column_is_listed(
    typed: psycopg.Connection, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    attach(server, server_url, client, public__types={"select": True})
    described = {c[0]: c[1] for c in run_within(client, "DESCRIBE pg.public.types")}
    assert described == {"n": "INTEGER", **{name: spec[2] for name, spec in TYPES.items()}}


def test_values_equal_what_postgres_has(
    typed: psycopg.Connection, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    """Of the supported types: `test_one_column_alone` reads the others."""
    attach(server, server_url, client, public__types={"select": True})
    supported = [name for name in TYPES if TYPES[name][2] != "n6k_unsupported"]
    served = ", ".join(in_postgres(name) for name in supported)
    expected = typed.execute(f"SELECT {served} FROM public.types ORDER BY n".encode()).fetchall()
    rows = run_within(
        client, f"SELECT n, {', '.join(in_duckdb(name) for name in supported)} FROM pg.public.types ORDER BY n"
    )
    assert [row[0] for row in rows] == [1, 2]
    for i, name in enumerate(supported):
        assert [row[i + 1] for row in rows] == [row[i] for row in expected], name


def test_one_column_alone(
    typed: psycopg.Connection,
    server: Server,
    server_url: str,
    client: duckdb.DuckDBPyConnection,
    subtests: pytest.Subtests,
) -> None:
    attach(server, server_url, client, public__types={"select": True})
    for name in TYPES:
        with subtests.test(name):
            expected = typed.execute(f"SELECT {in_postgres(name)} FROM public.types".encode()).fetchall()
            rows = run_within(client, f"SELECT {in_duckdb(name)} FROM pg.public.types")
            assert sorted(rows, key=str) == sorted(expected, key=str)


MOMENTS = [
    ("infinity", "infinity", "infinity"),
    ("-infinity", "-infinity", "-infinity"),
    ("0001-01-01", "0001-01-01 00:00:00", "0001-01-01 00:00:00+00"),
    ("1969-12-31", "1969-12-31 23:59:59.999999", "1969-12-31 23:59:59.999999+00"),
    ("2262-04-12", "2262-04-12 00:00:00", "2262-04-12 00:00:00+00"),
    ("9999-12-31", "9999-12-31 23:59:59", "9999-12-31 23:59:59+00"),
]


@pytest.mark.parametrize("moment", MOMENTS, ids=lambda m: m[0])
def test_extreme_moments(
    typed: psycopg.Connection,
    server: Server,
    server_url: str,
    client: duckdb.DuckDBPyConnection,
    moment: tuple[str, str, str],
) -> None:
    typed.execute("CREATE TABLE public.moments (d date, t timestamp, z timestamptz)")
    typed.execute("INSERT INTO public.moments VALUES (%s, %s, %s)", moment)
    attach(server, server_url, client, public__moments={"select": True})
    client.execute("SET TimeZone = 'UTC'")
    client.execute("CREATE TEMP TABLE got AS SELECT * FROM pg.public.moments")
    assert run_within(client, "SELECT d::VARCHAR, t::VARCHAR, z::VARCHAR FROM got") == [moment]


def test_value_that_cannot_be_served_is_an_error(
    typed: psycopg.Connection, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    typed.execute("CREATE TABLE public.grid (cells integer[], amount numeric(6,2))")
    typed.execute("INSERT INTO public.grid VALUES ('{{1,2},{3,4}}', 'NaN')")
    attach(server, server_url, client, public__grid={"select": True})
    with pytest.raises(duckdb.Error, match="cells"):
        run_within(client, "SELECT cells FROM pg.public.grid")
    with pytest.raises(duckdb.Error, match="amount"):
        run_within(client, "SELECT amount FROM pg.public.grid")


def test_count_needs_no_columns(
    typed: psycopg.Connection, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    attach(server, server_url, client, public__types={"select": True})
    assert run_within(client, "SELECT count(*) FROM pg.public.types") == [(2,)]


TOO_LONG = "12345678901234567.89"


NUMERICS = ["numeric", "numeric(50,2)"]


@pytest.fixture(params=NUMERICS)
def amounts(request: pytest.FixtureRequest, admin: psycopg.Connection) -> psycopg.Connection:
    admin.execute("SET client_min_messages = warning")
    admin.execute(
        f"DROP TABLE IF EXISTS public.amounts; CREATE TABLE public.amounts (n integer, amount {request.param})"
    )
    return admin


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT amount FROM pg.public.amounts",
        "SELECT n FROM pg.public.amounts WHERE amount > 1",
        "SELECT sum(amount) FROM pg.public.amounts",
    ],
    ids=["read", "filter", "sum"],
)
def test_numeric_that_does_not_fit_is_an_error(amounts: psycopg.Connection, pg_attach: PgAttach, sql: str) -> None:
    amounts.execute(f"INSERT INTO public.amounts VALUES (1, 1.25), (2, {TOO_LONG})")
    client = pg_attach(public__amounts={"select": True})
    with pytest.raises(duckdb.Error, match="amount"):
        run_within(client, sql)
    assert run_within(client, "SELECT count(n) FROM pg.public.amounts") == [(2,)]


def test_numerics_that_fit_are_served(amounts: psycopg.Connection, pg_attach: PgAttach) -> None:
    amounts.execute(
        "INSERT INTO public.amounts VALUES (1, 0.1), (2, NULL), (3, 'NaN'), (4, 123456789012.34), (5, -0.25)"
    )
    stored = amounts.execute("SELECT n, amount::float8 FROM public.amounts ORDER BY n").fetchall()
    client = pg_attach(public__amounts={"select": True})
    assert str(run_within(client, "SELECT * FROM pg.public.amounts ORDER BY n")) == str(stored)


def test_hidden_numeric_that_does_not_fit_is_not_told_of(amounts: psycopg.Connection, pg_attach: PgAttach) -> None:
    amounts.execute(f"INSERT INTO public.amounts VALUES (1, 1.25), (2, {TOO_LONG})")
    client = pg_attach(public__amounts={"select": "n = 1"})
    assert run_within(client, "SELECT amount FROM pg.public.amounts WHERE amount > 1") == [(1.25,)]


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE pg.public.amounts SET n = 9 WHERE amount > 1",
        "UPDATE pg.public.amounts SET amount = amount + 1",
        "DELETE FROM pg.public.amounts WHERE amount > 1",
    ],
    ids=["update", "assign", "delete"],
)
def test_change_that_reads_a_numeric_that_does_not_fit(
    amounts: psycopg.Connection, pg_attach: PgAttach, sql: str
) -> None:
    amounts.execute(f"INSERT INTO public.amounts VALUES (1, 1.25), (2, {TOO_LONG})")
    stored = rows(amounts, "SELECT * FROM public.amounts ORDER BY n")
    client = pg_attach(public__amounts={"select": True, "update": True, "delete": True})
    with pytest.raises(duckdb.Error, match="amount"):
        run_within(client, sql)
    assert rows(amounts, "SELECT * FROM public.amounts ORDER BY n") == stored


def test_change_does_not_tell_of_a_hidden_numeric(amounts: psycopg.Connection, pg_attach: PgAttach) -> None:
    amounts.execute(f"INSERT INTO public.amounts VALUES (1, 1.25), (2, {TOO_LONG})")
    client = pg_attach(public__amounts={"select": "n = 1", "update": True, "delete": True})
    run_within(client, "UPDATE pg.public.amounts SET amount = amount + 1 WHERE amount > 1")
    assert rows(amounts, "SELECT amount::text FROM public.amounts WHERE n = 1") == [("2.25",)]
    run_within(client, "DELETE FROM pg.public.amounts WHERE amount > 1")
    assert rows(amounts, "SELECT n FROM public.amounts") == [(2,)]


@pytest.mark.parametrize(
    "sql, written",
    [
        ("INSERT INTO pg.public.amounts VALUES (2, 12345678901234568)", 12345678901234568),
        ("INSERT INTO pg.public.amounts SELECT 2, amount FROM pg.public.amounts", 12345678901234568),
        ("UPDATE pg.public.amounts SET n = 2, amount = amount + 2", 12345678901234570),
    ],
    ids=["insert", "insert-select", "update"],
)
def test_every_digit_is_written(amounts: psycopg.Connection, pg_attach: PgAttach, sql: str, written: int) -> None:
    amounts.execute("INSERT INTO public.amounts VALUES (1, 12345678901234568)")
    run_within(pg_attach(public__amounts={"select": True, "insert": True, "update": True}), sql)
    assert rows(amounts, f"SELECT amount = {written} FROM public.amounts WHERE n = 2") == [(True,)]


def test_numeric_that_does_not_fit_under_an_odd_name(amounts: psycopg.Connection, pg_attach: PgAttach) -> None:
    name = quote_identifier('odd "na\\me')
    amounts.execute(f"ALTER TABLE public.amounts RENAME amount TO {name}".encode())
    amounts.execute(f"INSERT INTO public.amounts VALUES (1, 1.25), (2, {TOO_LONG})")
    client = pg_attach(public__amounts={"select": True, "update": True})
    assert run_within(client, f"SELECT {name} FROM pg.public.amounts WHERE n = 1") == [(1.25,)]
    for sql in (f"SELECT {name} FROM pg.public.amounts", f"UPDATE pg.public.amounts SET n = 9 WHERE {name} > 1"):
        with pytest.raises(duckdb.Error) as error:
            run_within(client, sql)
        assert 'odd "na\\me' in str(error.value)


@pytest.mark.parametrize("through", ["postgres", "remote"])
def test_column_not_supported_is_cast_from_its_own_type(
    tasks: psycopg.Connection,
    server: Server,
    server_url: str,
    web: Web,
    client: duckdb.DuckDBPyConnection,
    statements: Callable[[], list[str]],
    through: str,
    make_server: Callable[..., Server],
) -> None:
    """A money's text has its currency sign: only Postgres's cast of the money itself is a number. A remote that serves
    it sends the cast on."""
    tasks.execute("DROP TABLE IF EXISTS public.paid")
    tasks.execute("CREATE TABLE public.paid (n integer, m money)")
    tasks.execute("INSERT INTO public.paid VALUES (1, 12.34), (2, -1.5), (3, NULL)")
    add_postgres(server, "paid", public__paid={"select": True})
    url = server_url
    if through == "remote":
        remote = make_server()
        remote.add("paid", N6kRemote(f"n6k://{server_url}").provider("paid", grants=EVERYTHING))
        number = next(web.numbers)
        web.servers[number] = remote
        url = f"127.0.0.1:{web.port}/{number}"
    client.execute(f"ATTACH 'n6k://{url}' AS paid (TYPE n6k)")
    sql = "SELECT n, m::DECIMAL(10,2) FROM paid.public.paid ORDER BY n"
    assert run_within(client, sql) == [(1, Decimal("12.34")), (2, Decimal("-1.50")), (3, None)]
    before = len(statements())
    assert run_within(client, "SELECT n FROM paid.public.paid WHERE m::DECIMAL(10,2) > 0") == [(1,)]
    assert any("WHERE (CAST(CAST(" in s and " AS numeric(10, 2))" in s for s in statements()[before:]), statements()[
        before:
    ]
    assert run_within(client, "SELECT m::VARCHAR FROM paid.public.paid ORDER BY n") == [
        ("$12.34",),
        ("-$1.50",),
        (None,),
    ]
    with pytest.raises(duckdb.Error, match="cannot cast type money to integer"):
        run_within(client, "SELECT m::INTEGER FROM paid.public.paid")
    with pytest.raises(duckdb.Error, match="cast the column to another type to read it"):
        run_within(client, "SELECT m FROM paid.public.paid")


JSON_FILTERS = [
    """j = '{"a": 1}'""",
    """j = '{"a":1}'""",
    "j = b",
    "j < b",
    "j::VARCHAR LIKE '%a%'",
    "b IS NULL",
    """b = '{"a": 1, "c": null}'""",
]


def test_json_compares_as_duckdb_does(
    tasks: psycopg.Connection,
    server: Server,
    server_url: str,
    client: duckdb.DuckDBPyConnection,
    statements: Callable[[], list[str]],
    subtests: pytest.Subtests,
) -> None:
    """By its text, though Postgres compares a jsonb by its value and has no `=` of json."""
    tasks.execute("DROP TABLE IF EXISTS public.docs")
    tasks.execute("CREATE TABLE public.docs (n integer, j json, b jsonb)")
    tasks.execute(
        """INSERT INTO public.docs VALUES (1, '{"a": 1}', '{"a": 1}'), (2, '{"a":1}', '{"b": [1, 2]}'),
        (3, '[1, 2]', '{"a":1, "c": null}'), (4, NULL, NULL)"""
    )
    add_postgres(server, "docs", public__docs={"select": True, "insert": True})
    client.execute(f"ATTACH 'n6k://{server_url}' AS docs (TYPE n6k)")
    assert client.execute("SELECT typeof(j), typeof(b) FROM docs.public.docs LIMIT 1").fetchall() == [("JSON", "JSON")]
    client.execute("CREATE TEMP TABLE copied AS SELECT * FROM docs.public.docs")
    for where in JSON_FILTERS:
        with subtests.test(where):
            expected = run_within(client, f"SELECT n FROM copied WHERE {where} ORDER BY n")
            before = len(statements())
            assert run_within(client, f"SELECT n FROM docs.public.docs WHERE {where} ORDER BY n") == expected
            assert any("WHERE" in s for s in statements()[before:]), statements()[before:]
    ordered = "SELECT n FROM {} ORDER BY j NULLS LAST, n"
    assert run_within(client, ordered.format("docs.public.docs")) == run_within(client, ordered.format("copied"))
    assert run_within(client, "SELECT b FROM docs.public.docs WHERE n = 3") == [('{"a": 1, "c": null}',)]

    run_within(client, """INSERT INTO docs.public.docs VALUES (5, '{"x": [true]}', '{"y":  2}')""")
    assert tasks.execute("SELECT j::text, b::text FROM public.docs WHERE n = 5").fetchall() == [
        ('{"x": [true]}', '{"y": 2}')
    ]
    with pytest.raises(duckdb.Error):
        run_within(client, "INSERT INTO docs.public.docs VALUES (6, '{nope', NULL)")
    assert tasks.execute("SELECT count(*) FROM public.docs WHERE n = 6").fetchall() == [(0,)]


ENUM_FILTERS = ["p > 'low'", "p = 'nope'", "p > q", "p = q", "p IN ('high', 'nope')", "p::VARCHAR < 'm'"]


def test_enum_compares_as_duckdb_does(
    tasks: psycopg.Connection,
    server: Server,
    server_url: str,
    client: duckdb.DuckDBPyConnection,
    statements: Callable[[], list[str]],
    subtests: pytest.Subtests,
) -> None:
    """By its labels' order, or as text beside a text, which Postgres alone would not."""
    tasks.execute("DROP TABLE IF EXISTS public.levels; DROP TYPE IF EXISTS public.n6k_size")
    tasks.execute("CREATE TYPE public.n6k_size AS ENUM ('small', 'large', 'high', 'low')")
    tasks.execute("CREATE TABLE public.levels (n integer, p public.n6k_size, q public.n6k_size)")
    tasks.execute(
        "INSERT INTO public.levels VALUES (1, 'low', 'small'), (2, 'high', 'large'), (3, 'small', 'low'), (4, NULL, 'high')"
    )
    add_postgres(server, "levels", public__levels={"select": True, "insert": True})
    client.execute(f"ATTACH 'n6k://{server_url}' AS levels (TYPE n6k)")
    kind = "ENUM('small', 'large', 'high', 'low')"
    assert client.execute("SELECT typeof(p) FROM levels.public.levels LIMIT 1").fetchall() == [(kind,)]
    client.execute("CREATE TEMP TABLE copied AS SELECT * FROM levels.public.levels")
    for where in ENUM_FILTERS:
        with subtests.test(where):
            expected = run_within(client, f"SELECT n FROM copied WHERE {where} ORDER BY n")
            before = len(statements())
            assert run_within(client, f"SELECT n FROM levels.public.levels WHERE {where} ORDER BY n") == expected
            assert any("WHERE" in s for s in statements()[before:]), statements()[before:]
    for sql in ["SELECT n FROM {} ORDER BY p NULLS LAST", "SELECT max(p), min(q) FROM {}"]:
        with subtests.test(sql):
            assert run_within(client, sql.format("levels.public.levels")) == run_within(client, sql.format("copied"))
    run_within(client, "INSERT INTO levels.public.levels VALUES (5, 'large', NULL)")
    assert tasks.execute("SELECT p::text FROM public.levels WHERE n = 5").fetchall() == [("large",)]
    with pytest.raises(duckdb.Error):
        run_within(client, "INSERT INTO levels.public.levels VALUES (6, 'nope', NULL)")
    tasks.execute("DROP TABLE public.levels; DROP TYPE public.n6k_size")


def test_column_not_supported_is_read_by_postgres_alone(
    typed: psycopg.Connection,
    server: Server,
    server_url: str,
    client: duckdb.DuckDBPyConnection,
    statements: Callable[[], list[str]],
) -> None:
    """A citext compares as Postgres compares it: here nothing could."""
    attach(server, server_url, client, public__types={"select": True})
    before = len(statements())
    assert run_within(client, "SELECT n FROM pg.public.types WHERE citext_ = 'mixed'") == [(1,)]
    assert any("WHERE" in s for s in statements()[before:]), statements()[before:]
    with pytest.raises(duckdb.Error, match="a cast to UTINYINT in postgres"):
        run_within(client, "SELECT citext_::UTINYINT FROM pg.public.types")
