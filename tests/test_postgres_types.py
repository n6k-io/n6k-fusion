"""Every Postgres column type is served, and reads as Postgres has it."""

from collections.abc import Iterator

import duckdb
import psycopg
import pytest

from n6k_fusion import Server

from test_attach import run_within
from test_postgres import PG, PG_DATABASE, pg_tables, postgres  # noqa: F401  (pg_tables is a fixture)

# column: (Postgres type, value, DuckDB type, cast it is served through)
TYPES: dict[str, tuple[str, str, str, str | None]] = {
    "bool_": ("boolean", "true", "BOOLEAN", None),
    "int2_": ("smallint", "-32768", "SMALLINT", None),
    "int4_": ("integer", "-2147483648", "INTEGER", None),
    "int8_": ("bigint", "9223372036854775807", "BIGINT", None),
    "float4_": ("real", "1.5", "FLOAT", None),
    "float8_": ("double precision", "'-Infinity'", "DOUBLE", None),
    "numeric_": ("numeric(12,4)", "-12345678.9012", "DECIMAL(12,4)", None),
    "numeric_38": ("numeric(38,10)", "1234567890123456789012345678.0123456789", "DECIMAL(38,10)", None),
    "numeric_bare": ("numeric", "0.1", "DOUBLE", "double precision"),
    "numeric_wide": ("numeric(50,2)", "12.25", "DOUBLE", "double precision"),
    "text_": ("text", "'a\\b''c'", "VARCHAR", None),
    "varchar_": ("varchar(20)", "'v'", "VARCHAR", None),
    "char_": ("char(5)", "'ab'", "VARCHAR", "text"),
    "uuid_": ("uuid", "'A0EEBC99-9c0b-4ef8-bb6d-6bb9bd380a11'", "VARCHAR", "text"),
    "bytea_": ("bytea", r"'\x00ff10'", "BLOB", None),
    "date_": ("date", "'2024-02-29'", "DATE", None),
    "time_": ("time", "'23:59:59.123456'", "TIME", None),
    "timestamp_": ("timestamp", "'2024-02-29 12:34:56.789012'", "TIMESTAMP", None),
    "timestamptz_": ("timestamptz", "'2024-02-29 12:34:56.789012+05'", "TIMESTAMP WITH TIME ZONE", None),
    "interval_": ("interval", "'1 mon 2 days 03:00'", "VARCHAR", "text"),
    "json_": ("json", """'{"a": [1, null]}'""", "VARCHAR", "text"),
    "jsonb_": ("jsonb", """'{"b": "x''y"}'""", "VARCHAR", "text"),
    "enum_": ("n6k_level", "'high'", "VARCHAR", "text"),
    "citext_": ("citext", "'MiXed'", "VARCHAR", "text"),
    "range_": ("int4range", "'[1,5)'", "VARCHAR", "text"),
    "inet_": ("inet", "'10.0.0.1/8'", "VARCHAR", "text"),
    "domain_": ("n6k_positive", "7", "INTEGER", "integer"),
    "int_array": ("integer[]", "'{1,NULL,3}'", "INTEGER[]", None),
    "text_array": ("text[]", """'{a,"b,c",NULL}'""", "VARCHAR[]", None),
    "empty_array": ("bigint[]", "'{}'", "BIGINT[]", None),
    "numeric_array": ("numeric(6,2)[]", "'{1.25,-3.5}'", "DECIMAL(6,2)[]", None),
    "enum_array": ("n6k_level[]", "'{low,high}'", "VARCHAR", "text"),
    'odd "na\\me': ("integer", "5", "INTEGER", None),
    'odd "ca\\st': ("n6k_level", "'low'", "VARCHAR", "text"),
}


def quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def in_postgres(name: str) -> str:
    """What the column's served value is, read by Postgres."""
    pg_type, _, _, cast = TYPES[name]
    if pg_type == "timestamptz":
        return f"{quoted(name)} AT TIME ZONE 'UTC'"
    return quoted(name) + (f"::{cast}" if cast else "")


def in_duckdb(name: str) -> str:
    """DuckDB's Python client needs pytz to return a TIMESTAMPTZ."""
    return f"{quoted(name)} AT TIME ZONE 'UTC'" if TYPES[name][0] == "timestamptz" else quoted(name)


@pytest.fixture
def typed(pg_tables: None, server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> Iterator[psycopg.Connection]:
    """``public.types``: a row of values, then a row of nulls."""
    with psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"], autocommit=True) as conn:
        conn.execute("SET client_min_messages = warning")
        conn.execute("CREATE EXTENSION IF NOT EXISTS citext")
        conn.execute("DROP TABLE IF EXISTS public.types, public.moments, public.grid")
        conn.execute("DROP TYPE IF EXISTS public.n6k_level; DROP DOMAIN IF EXISTS public.n6k_positive")
        conn.execute("CREATE TYPE public.n6k_level AS ENUM ('low', 'medium', 'high')")
        conn.execute("CREATE DOMAIN public.n6k_positive AS integer CHECK (VALUE > 0)")
        columns = ", ".join(f"{quoted(name)} {spec[0]}" for name, spec in TYPES.items())
        values = ", ".join(spec[1] for spec in TYPES.values())
        conn.execute(f"CREATE TABLE public.types (n integer, {columns})".encode())
        conn.execute(f"INSERT INTO public.types VALUES (1, {values}), (2{', NULL' * len(TYPES)})".encode())
        yield conn


def attach(server: Server, server_url: str, client: duckdb.DuckDBPyConnection, **grants: dict[str, object]) -> None:
    server.add("pg", postgres(**grants))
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
    attach(server, server_url, client, public__types={"select": True})
    served = ", ".join(in_postgres(name) for name in TYPES)
    expected = typed.execute(f"SELECT {served} FROM public.types ORDER BY n".encode()).fetchall()
    rows = run_within(client, f"SELECT n, {', '.join(in_duckdb(name) for name in TYPES)} FROM pg.public.types ORDER BY n")
    assert [row[0] for row in rows] == [1, 2]
    for i, name in enumerate(TYPES):
        assert [row[i + 1] for row in rows] == [row[i] for row in expected], name


@pytest.mark.parametrize("name", TYPES)
def test_one_column_alone(
    typed: psycopg.Connection, server: Server, server_url: str, client: duckdb.DuckDBPyConnection, name: str
) -> None:
    attach(server, server_url, client, public__types={"select": True})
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
