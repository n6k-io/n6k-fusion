"""``N6kRemote``: what a remote n6k server serves, served again. Against this server, and DuckDB's."""

import asyncio
import contextlib
import gc
import logging
import math
import re
import socket
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import closing
from typing import Any

import duckdb
import psycopg
import pyarrow as pa
import pytest
from conftest import Hosted, Web
from helpers import EVERYTHING, ITEMS, add_postgres, connect, free_port, run_within, wait_until_open
from n6k_fusion import Event, N6kRemote, PythonDatabase, Rows, Server, Unavailable
from n6k_fusion.grants import Grants
from n6k_fusion.n6k import _listen
from n6k_server.extension import load_n6k_server

ORDERS = pa.schema([("oid", pa.int64()), ("item", pa.int64()), ("qty", pa.int32())])
DATA = {
    "items": pa.Table.from_pylist(
        [
            {"id": 1, "name": "ann", "price": 1.5, "cat": "x"},
            {"id": 2, "name": "bob", "price": math.inf, "cat": "y"},
            {"id": 3, "name": None, "price": math.nan, "cat": "x"},
            {"id": 4, "name": "dee", "price": None, "cat": None},
            {"id": 5, "name": 'Eve\'s \\ "x"', "price": -math.inf, "cat": "y"},
        ],
        schema=ITEMS,
    ),
    "orders": pa.Table.from_pylist(
        [{"oid": n, "item": item, "qty": n * 2} for n, item in enumerate([1, 1, 2, 5, None, 9], start=10)],
        schema=ORDERS,
    ),
}


class OfDuckDB:
    """``src``, served by DuckDB's n6k server."""

    def __init__(self) -> None:
        self.con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
        load_n6k_server(self.con)
        self.con.execute("ATTACH ':memory:' AS src")
        self.serving: threading.Thread | None = None
        self.url = ""

    def reset(self) -> None:
        """Leaves ``DATA`` in ``src``, and nothing else."""
        for kind, listed in (
            ("TABLE", "table_name FROM duckdb_tables()"),
            ("TYPE", "type_name FROM duckdb_types()"),
            ("MACRO TABLE", "function_name FROM duckdb_functions()"),
        ):
            made = self.con.execute(f"SELECT DISTINCT {listed} WHERE database_name = 'src' AND NOT internal").fetchall()
            for (name,) in made:
                self.con.execute(f"DROP {kind} src.{name}")
        for name, rows in DATA.items():
            self.con.register("given", rows)
            self.con.execute(f"CREATE TABLE src.{name} AS FROM given")
            self.con.execute(f"ALTER TABLE src.{name} ADD PRIMARY KEY ({rows.column_names[0]})")
            self.con.unregister("given")

    def serve(self) -> str:
        if self.serving is not None:
            return self.url
        port = free_port()
        serving = self.con.cursor()
        load_n6k_server(serving)

        def run() -> None:
            try:
                serving.execute(f"CALL n6k_serve_http('127.0.0.1', {port}, 'src')")
            except duckdb.Error:
                pass

        self.interrupt = serving.interrupt
        self.serving = threading.Thread(target=run, daemon=True)
        self.serving.start()
        deadline = time.monotonic() + 10
        while True:
            try:
                with closing(socket.create_connection(("127.0.0.1", port), timeout=0.5)):
                    self.url = f"n6k://127.0.0.1:{port}"
                    return self.url
            except OSError:
                assert time.monotonic() < deadline
                time.sleep(0.02)

    def stop(self) -> None:
        if self.serving is not None:
            self.interrupt()
            self.serving.join(timeout=10)


@pytest.fixture(scope="module")
def duckdb_server() -> Iterator[OfDuckDB]:
    remote = OfDuckDB()
    yield remote
    remote.stop()


@pytest.fixture(autouse=True)
def collect_servers_after_test() -> Iterator[None]:
    """A server keeps its connections to a remote until collected."""
    yield
    gc.collect()


@pytest.fixture
def of_duckdb(duckdb_server: OfDuckDB) -> OfDuckDB:
    duckdb_server.reset()
    return duckdb_server


@pytest.fixture
def hosts(web: Web) -> Iterator[Callable[[Server], str]]:
    numbers: list[int] = []

    def serve(server: Server) -> str:
        numbers.append(next(web.numbers))
        web.servers[numbers[-1]] = server
        return f"n6k://127.0.0.1:{web.port}/{numbers[-1]}"

    yield serve
    for number in numbers:
        web.servers.pop(number, None)


class Kept:
    """Tables a host keeps, which write hooks change."""

    def __init__(self) -> None:
        self.rows = {name: {row[rows.column_names[0]]: row for row in rows.to_pylist()} for name, rows in DATA.items()}
        self.functions = PythonDatabase()
        self.calls: list[str] = []
        for name, rows in DATA.items():
            self.add(name, rows.schema)

    def add(self, name: str, schema: pa.Schema) -> None:
        key, held = schema.names[0], self.rows[name]

        def put(rows: Rows) -> None:
            held.update({row[key]: row for row in rows.to_pylist()})

        def change(rows: Rows) -> None:
            for row in rows.to_pylist():
                held[row[key]] = held[row[key]] | row

        def drop(keys: Rows) -> None:
            for row in keys.to_pylist():
                del held[row[key]]

        def insert(rows: Rows) -> None:
            self.calls.append("insert")
            put(rows)

        def merge(inserts: Rows, updates: Rows, columns: list[str], deletes: Rows) -> None:
            self.calls.append("merge")
            drop(deletes)
            change(updates)
            put(inserts)

        self.functions.table(
            f"main.{name}",
            lambda: pa.Table.from_pylist(list(held.values()), schema=schema),
            primary_keys=[key],
            on_insert=insert,
            on_update=lambda rows, columns: change(rows),
            on_delete=drop,
            on_merge=merge,
        )


def functions() -> PythonDatabase:
    functions = PythonDatabase()
    for name, rows in DATA.items():
        key = rows.column_names[0]

        def held(rows: pa.Table = rows) -> pa.Table:
            return rows

        functions.table(f"main.{name}", held, primary_keys=[key])
    return functions


@pytest.fixture(params=["fusion", pytest.param("duckdb", marks=pytest.mark.integration)])
def url(request: pytest.FixtureRequest, hosts: Callable[[Server], str]) -> str:
    if request.param == "duckdb":
        remote: OfDuckDB = request.getfixturevalue("of_duckdb")
        return remote.serve()
    server = Server()
    server.add("src", Kept().functions)
    return hosts(server)


@pytest.fixture
def local() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS d")
    for name, rows in DATA.items():
        con.register("given", rows)
        con.execute(f"CREATE TABLE d.{name} AS FROM given")
    return con


def nan_comparable(rows: list[tuple[object, ...]]) -> list[tuple[object, ...]]:
    """NaN is not equal to itself."""
    return [tuple("nan" if isinstance(v, float) and math.isnan(v) else v for v in row) for row in rows]


QUERIES = [
    "SELECT * FROM d.items ORDER BY id",
    "SELECT name FROM d.items WHERE id > 1 AND cat = 'y' ORDER BY id",
    "SELECT name FROM d.items WHERE name = 'Eve''s \\ \"x\"'",
    "SELECT id FROM d.items WHERE cat IS NULL OR name IS NOT NULL ORDER BY id DESC",
    "SELECT id FROM d.items WHERE name LIKE '%e%' ORDER BY id",
    "SELECT id FROM d.items WHERE price = 'inf'::DOUBLE",
    "SELECT id FROM d.items WHERE price = 'nan'::DOUBLE",
    "SELECT id FROM d.items WHERE price > 1 ORDER BY id",
    "SELECT id, price FROM d.items ORDER BY price DESC NULLS LAST, id LIMIT 2 OFFSET 1",
    "SELECT id FROM d.items ORDER BY id LIMIT 2",
    "SELECT count(*) FROM d.items",
    "SELECT count(*), count(name), min(id), max(name) FROM d.items",
    "SELECT cat, count(*), min(price) FROM d.items GROUP BY cat ORDER BY cat",
    "SELECT DISTINCT cat FROM d.items ORDER BY cat",
    "SELECT count(DISTINCT cat) FROM d.items",
    "SELECT sum(price) FROM d.items WHERE id = 1",
    "SELECT i.name, o.qty FROM d.items i JOIN d.orders o ON i.id = o.item ORDER BY o.oid",
    "SELECT i.id, o.oid FROM d.items i LEFT JOIN d.orders o ON i.id = o.item ORDER BY 1, 2",
    "SELECT i.id, o.oid FROM d.items i FULL JOIN d.orders o ON i.id = o.item ORDER BY 1, 2",
    "SELECT i.id, o.oid FROM d.items i FULL JOIN d.orders o ON i.id = o.item AND o.qty > 20 ORDER BY 1, 2",
    "SELECT id FROM d.items WHERE id IN (SELECT item FROM d.orders) ORDER BY id",
    "SELECT id FROM d.items WHERE id NOT IN (SELECT item FROM d.orders) ORDER BY id",
    "SELECT id FROM d.items WHERE id NOT IN (SELECT item FROM d.orders WHERE item IS NOT NULL) ORDER BY id",
    "SELECT id, id IN (SELECT item FROM d.orders) FROM d.items ORDER BY id",
    "SELECT id FROM d.items i WHERE EXISTS (SELECT 1 FROM d.orders WHERE item = i.id) ORDER BY id",
    "SELECT id FROM d.items i WHERE NOT EXISTS (SELECT 1 FROM d.orders WHERE item = i.id) ORDER BY id",
    "SELECT id FROM d.items UNION ALL SELECT item FROM d.orders ORDER BY 1",
    "SELECT id, row_number() OVER (PARTITION BY cat ORDER BY id DESC) FROM d.items ORDER BY id",
    "SELECT id, count(*) OVER (PARTITION BY cat) FROM d.items ORDER BY id",
    "SELECT id, rank() OVER (ORDER BY cat) AS r FROM d.items ORDER BY id",
    "SELECT CASE WHEN id < 3 THEN 'low' WHEN id = 3 THEN name END FROM d.items ORDER BY id",
    "SELECT id + 1, id * 2, id / 2 FROM d.items ORDER BY id",
    "SELECT upper(name), coalesce(cat, 'none') FROM d.items ORDER BY id",
    "SELECT sum(qty) FROM d.orders WHERE qty BETWEEN 20 AND 24",
    "SELECT id FROM d.items WHERE id = (SELECT max(item) - 4 FROM d.orders)",
    "SELECT * FROM (SELECT id FROM d.items ORDER BY id LIMIT 3) WHERE id > 1 ORDER BY id",
]


@pytest.fixture
def remote(url: str, server: Server, host: str) -> duckdb.DuckDBPyConnection:
    server.add("d", N6kRemote(url).provider("src", grants=EVERYTHING))
    return connect(host, "ann/1")


def test_same_answers(
    remote: duckdb.DuckDBPyConnection, local: duckdb.DuckDBPyConnection, subtests: pytest.Subtests
) -> None:
    for sql in QUERIES:
        with subtests.test(sql):
            assert nan_comparable(run_within(remote, sql)) == nan_comparable(local.execute(sql).fetchall())


@pytest.mark.parametrize(
    "select",
    [
        "true",
        "id > 1",
        "cat = 'x' OR cat IS NULL",
        "id / 2 = 1",
        "upper(name) <> 'BOB'",
        "substr(name, 1, 1) = 'b'",
        "price < 2",
    ],
)
def test_rows_a_grant_hides(url: str, server: Server, host: str, hosts: Callable[[Server], str], select: str) -> None:
    """Whatever of it the remote can run, and though some means another thing there."""
    direct = Server()
    grants: dict[str, dict[str, Any]] = {"main.items": {"select": select}}
    provided = functions()
    provided.set_grants(grants)
    direct.add("d", provided)
    server.add("d", N6kRemote(url).provider("src", grants=grants))
    clients = [connect(host, "ann/1"), connect(hosts(direct).removeprefix("n6k://"), "ann/1")]
    for sql in (
        "SELECT * FROM d.items ORDER BY id",
        "SELECT count(*) FROM d.items",
        "SELECT name FROM d.items WHERE id + 1 > 2 ORDER BY name",
        "SELECT cat, count(*) FROM d.items GROUP BY cat ORDER BY cat",
    ):
        found, expected = (nan_comparable(run_within(client, sql)) for client in clients)
        assert found == expected, sql


def test_work_goes_to_the_remote(server: Server, host: str, hosts: Callable[[Server], str]) -> None:
    events: list[Event] = []
    remote = Server(on_event=events.append)
    remote.add("src", functions())
    server.add("d", N6kRemote(hosts(remote)).provider("src", grants=EVERYTHING))
    client = connect(host, "ann/1")
    for sql, rows in (
        ("SELECT count(*) FROM d.items", 1),
        ("SELECT id FROM d.items WHERE id = 2", 1),
        ("SELECT id FROM d.items ORDER BY id LIMIT 2", 2),
        ("SELECT i.id FROM d.items i JOIN d.orders o ON i.id = o.item", 4),
        ("SELECT cat, count(*) FROM d.items GROUP BY cat", 3),
        ("SELECT row_number() OVER (ORDER BY id) FROM d.items", 5),
    ):
        events.clear()
        run_within(client, sql)
        deadline = time.monotonic() + 5
        while not (sent := [e.rows for e in events if e.kind == "statement"]):
            assert time.monotonic() < deadline
            time.sleep(0.01)
        assert sent == [rows], sql


TYPES = {
    "b": ("BOOLEAN", "true"),
    "i1": ("TINYINT", "-1"),
    "i2": ("SMALLINT", "-2"),
    "i4": ("INTEGER", "-4"),
    "u1": ("UTINYINT", "200"),
    "u8": ("UBIGINT", "18446744073709551615"),
    "h": ("HUGEINT", "-170141183460469231731687303715884105728"),
    "uh": ("UHUGEINT", "340282366920938463463374607431768211455"),
    "bn": ("BIGNUM", "'-1234567890123456789012345678901234567890123456789012345678901234567890'::BIGNUM"),
    "f": ("FLOAT", "1.5"),
    "bl": ("BLOB", "'\\x00\\xFFa'::BLOB"),
    "da": ("DATE", "DATE '2026-12-16'"),
    "ti": ("TIME", "TIME '01:02:03.456789'"),
    "tt": ("TIMETZ", "TIMETZ '01:02:03.456789+05:30'"),
    "bt": ("BIT", "'10110'::BIT"),
    "ts": ("TIMESTAMP", "TIMESTAMP '2026-12-16 01:02:03.456789'"),
    "tz": ("TIMESTAMPTZ", "TIMESTAMPTZ '2026-12-16 01:02:03.456789+00'"),
    "tn": ("TIMESTAMP_NS", "TIMESTAMP_NS '2026-12-16 01:02:03.456789123'"),
    "de": ("DECIMAL(10,2)", "12345678.90"),
    "u": ("UUID", "'6ba7b810-9dad-11d1-80b4-00c04fd430c8'::UUID"),
    "l": ("INTEGER[]", "[1, NULL, 3]"),
    "lb": ("BOOLEAN[]", "[true, false]"),
    "lh": ("HUGEINT[]", "[-170141183460469231731687303715884105728, NULL]"),
    "m": ("MAP(INTEGER, INTEGER[])", "MAP {1: [2], 3: NULL}"),
    "un": ("UNION(i INTEGER, s VARCHAR)", "union_value(s := 'x')"),
    "g": ("GEOMETRY", "'POINT (1 2)'::GEOMETRY"),
    "e": ("src.mood", "'it''s'"),
}


NO_CONSTANTS = {"m", "un", "g"}
"""Of types fusion reads no constant of: none is compared to one, or written as one."""


def as_served(column: str) -> str:
    """Its value as the type it is served as: the client names a number this large by a type of its own."""
    value = TYPES[column][1].removesuffix("::UUID")
    return {
        "u8": f"'{value}'::UBIGINT",
        "h": f"'{value}'::HUGEINT",
        "uh": f"'{value}'::UHUGEINT",
        "lh": "['-170141183460469231731687303715884105728'::HUGEINT, NULL]",
    }.get(column, value)


def test_types(of_duckdb: OfDuckDB, server: Server, host: str) -> None:
    con = of_duckdb.con
    con.execute("CREATE TYPE src.mood AS ENUM ('sad', 'it''s')")
    con.execute(f"CREATE TABLE src.types (n INTEGER, {', '.join(f'{c} {t}' for c, (t, _) in TYPES.items())})")
    con.execute(f"INSERT INTO src.types VALUES (1, {', '.join(v for _, v in TYPES.values())})")
    con.execute(f"INSERT INTO src.types VALUES (2{', NULL' * len(TYPES)})")
    as_text = ", ".join(f"{column}::VARCHAR AS {column}" for column in ("e",))
    stored = con.execute(f"SELECT * REPLACE ({as_text}, epoch_us(tz) AS tz) FROM src.types ORDER BY n").fetchall()
    server.add("d", N6kRemote(of_duckdb.serve()).provider("src", grants=EVERYTHING))
    client = connect(host, "ann/1")
    for i, column in enumerate(TYPES, start=1):
        # Python takes one with a time zone only where `pytz` is.
        read = "epoch_us(tz)" if column == "tz" else column
        assert run_within(client, f"SELECT {read} FROM d.types ORDER BY n") == [(row[i],) for row in stored], column
    for column in TYPES.keys() - NO_CONSTANTS:
        sql = f"SELECT n FROM d.types WHERE {column} = {as_served(column)}"
        assert run_within(client, sql) == [(1,)], column
    assert run_within(client, "SELECT n FROM d.types WHERE u8 > n") == [(1,)]
    assert run_within(client, "SELECT typeof(h), typeof(tt), typeof(m) FROM d.types LIMIT 1") == [
        ("HUGEINT", "TIME WITH TIME ZONE", "MAP(INTEGER, INTEGER[])")
    ]


def test_unsupported_column_is_read_only_as_text(of_duckdb: OfDuckDB, server: Server, host: str) -> None:
    of_duckdb.con.execute("CREATE TABLE src.bits AS SELECT 1 AS a, 'x'::VARIANT AS v, ['y'::VARIANT] AS l")
    server.add("d", N6kRemote(of_duckdb.serve()).provider("src", grants=EVERYTHING))
    client = connect(host, "ann/1")
    assert run_within(client, "SELECT a, v::VARCHAR, l::VARCHAR FROM d.bits") == [(1, "x", "[y]")]
    for column, named in [("v", "VARIANT"), ("l", r"VARIANT\[\]")]:
        with pytest.raises(duckdb.Error, match=f'column "{column}": {named} is not a type n6k-fusion supports'):
            run_within(client, f"SELECT {column} FROM d.bits")


def read_many(url: str, server: Server, host: str, n: int) -> None:
    server.add("d", N6kRemote(url).provider("src", grants=EVERYTHING))
    rows = run_within(connect(host, "ann/1"), "SELECT id, name FROM d.many", 60)
    assert sorted(rows) == [(i, "x" * 50) for i in range(n)]


def test_large_read_of_fusion(server: Server, host: str, hosts: Callable[[Server], str]) -> None:
    n = 300_000
    many = PythonDatabase()
    many.table("many", lambda: pa.table({"id": range(n), "name": ["x" * 50] * n}))
    remote = Server()
    remote.add("src", many)
    read_many(hosts(remote), server, host, n)


def test_large_read_of_duckdb(server: Server, host: str, of_duckdb: OfDuckDB) -> None:
    n = 300_000
    of_duckdb.con.execute(f"CREATE TABLE src.many AS SELECT i AS id, repeat('x', 50) AS name FROM range({n}) t(i)")
    read_many(of_duckdb.serve(), server, host, n)


def test_reads_side_by_side_in_a_transaction(of_duckdb: OfDuckDB, server: Server, host: str) -> None:
    """One link runs one statement at a time, and a join here takes from both."""
    of_duckdb.con.execute("CREATE TABLE src.many AS SELECT i AS id FROM range(100000) t(i)")
    server.add(
        "d",
        N6kRemote(of_duckdb.serve()).provider("src", grants={"*": {"select": "id / 1 >= 0"}, "main.orders": {}}),
    )
    client = connect(host, "ann/1")
    client.execute("BEGIN")
    joined = "SELECT count(*) FROM d.many a JOIN d.many b USING (id) JOIN d.many c USING (id)"
    union = "SELECT count(*) FROM (SELECT id FROM d.many UNION ALL SELECT id FROM d.many)"
    for sql, count in ((joined, 100_000), (union, 200_000)):
        assert run_within(client, sql, 60) == [(count,)]
    assert len(run_within(client, "SELECT id FROM d.many LIMIT 3")) == 3
    client.execute("COMMIT")


# Writes

WRITES = [
    "INSERT INTO d.items VALUES (6, 'fay', 6.5, 'x'), (7, NULL, 'nan', 'y')",
    "INSERT INTO d.items (id, cat) VALUES (6, 'x')",
    "INSERT INTO d.items SELECT oid, 'o' || qty, qty / 4, 'x' FROM d.orders WHERE qty > 22",
    "UPDATE d.items SET price = 9.5 WHERE id = 1",
    "UPDATE d.items SET price = id * 2.0, name = upper(name) WHERE cat = 'x'",
    "UPDATE d.items SET name = substr(name, 2)",
    "UPDATE d.items SET price = o.qty FROM d.orders o WHERE o.item = d.items.id AND o.qty > 20",
    "UPDATE d.items SET price = 0 WHERE id > 100",
    "UPDATE d.items SET price = (SELECT max(qty) FROM d.orders) WHERE id = 2",
    "DELETE FROM d.items WHERE id = 2",
    "DELETE FROM d.items WHERE cat IS NULL OR substr(name, 1, 1) = 'a'",
    "DELETE FROM d.items USING d.orders o WHERE o.item = d.items.id",
    "DELETE FROM d.items",
    (
        "MERGE INTO d.items t USING (VALUES (1, 'new', 'x'), (8, 'hal', 'y'), (2, 'gone', 'y')) s(id, name, cat) ON t.id = s.id "
        "WHEN MATCHED AND s.name = 'gone' THEN DELETE WHEN MATCHED THEN UPDATE SET name = s.name "
        "WHEN NOT MATCHED THEN INSERT (id, name, cat) VALUES (s.id, s.name, s.cat)"
    ),
    (
        "MERGE INTO d.items t USING d.orders s ON t.id = s.oid - 9 WHEN MATCHED THEN UPDATE SET price = s.qty "
        "WHEN NOT MATCHED BY SOURCE THEN DELETE"
    ),
]
ALL_ROWS = {"select": True, "insert": True, "update": True, "delete": True}
GRANTED: dict[str, dict[str, Any]] = {
    "every row": ALL_ROWS,
    "a filter for the remote": {**ALL_ROWS, "select": "id < 1000", "update": {"using": "id < 1000"}},
    "a filter for here": {**ALL_ROWS, "select": "id / 1 < 1000", "delete": "substr(coalesce(name, ''), 1, 1) <> '#'"},
    "checks": {**ALL_ROWS, "insert": {"check": "id < 1000"}, "update": {"check": "id > 0"}},
}


@pytest.mark.parametrize("granted", GRANTED)
@pytest.mark.parametrize("sql", WRITES)
def test_writes_do_what_they_do_here(
    url: str, server: Server, host: str, local: duckdb.DuckDBPyConnection, sql: str, granted: str
) -> None:
    server.add(
        "d",
        N6kRemote(url).provider("src", grants={"main.items": GRANTED[granted], "main.orders": {"select": True}}),
    )
    client = connect(host, "ann/1")
    counted = [run_within(client, sql), local.execute(sql).fetchall()]
    assert counted[0] == counted[1]
    every = "SELECT * FROM d.items ORDER BY id"
    assert nan_comparable(run_within(client, every)) == nan_comparable(local.execute(every).fetchall())


@pytest.mark.parametrize("granted", GRANTED)
def test_returning(url: str, server: Server, host: str, local: duckdb.DuckDBPyConnection, granted: str) -> None:
    server.add("d", N6kRemote(url).provider("src", grants={"main.items": GRANTED[granted]}))
    client = connect(host, "ann/1")
    for sql in (
        "INSERT INTO d.items VALUES (6, 'fay', 6.5, 'x') RETURNING id, name",
        "UPDATE d.items SET price = 2.5 WHERE id < 3 RETURNING *",
        "DELETE FROM d.items WHERE id = 1 RETURNING price, name",
    ):
        assert sorted(run_within(client, sql)) == sorted(local.execute(sql).fetchall()), sql


def test_writes_in_a_transaction(of_duckdb: OfDuckDB, server: Server, host: str) -> None:
    server.add("d", N6kRemote(of_duckdb.serve()).provider("src", grants=EVERYTHING))
    client = connect(host, "ann/1")
    stored = "SELECT id, price FROM src.items WHERE id IN (1, 6, 7) ORDER BY id"
    for end, after in (("ROLLBACK", [(1, 1.5)]), ("COMMIT", [(1, 7.0), (6, None)])):
        client.execute("BEGIN")
        run_within(client, "INSERT INTO d.items (id) VALUES (6), (7)")
        run_within(client, "UPDATE d.items SET price = 7 WHERE id = 1")
        run_within(client, "DELETE FROM d.items WHERE id = 7")
        assert run_within(client, "SELECT count(*) FROM d.items") == [(6,)]
        assert of_duckdb.con.cursor().execute(stored).fetchall() == [(1, 1.5)]
        client.execute(end)
        assert of_duckdb.con.cursor().execute(stored).fetchall() == after


def test_write_a_grant_narrows_of_a_table_without_a_key_is_refused(
    of_duckdb: OfDuckDB, server: Server, host: str
) -> None:
    of_duckdb.con.execute("CREATE TABLE src.loose AS SELECT * FROM (VALUES (1, 'a'), (1, 'a'), (2, 'b')) t(n, s)")
    grants: Grants = {"main.loose": {**ALL_ROWS, "select": "n / 1 > 0"}}
    server.add("d", N6kRemote(of_duckdb.serve()).provider("src", grants=grants))
    client = connect(host, "ann/1")
    for sql in ["UPDATE d.loose SET s = 'c' WHERE n = 1", "DELETE FROM d.loose WHERE n = 2"]:
        with pytest.raises(duckdb.Error, match="main.loose, which has no primary key"):
            run_within(client, sql)
    assert run_within(client, "INSERT INTO d.loose VALUES (3, 'c')") == [(1,)]
    rows = [(1, "a"), (1, "a"), (2, "b"), (3, "c")]
    assert sorted(of_duckdb.con.cursor().execute("FROM src.loose").fetchall()) == rows


@pytest.mark.parametrize(
    "sql, count",
    [
        ("UPDATE d.items SET price = 1 FROM d.large l WHERE l.k = d.items.id AND l.v * 10 > 0", 1),
        ("UPDATE d.items SET price = l.v * 10 FROM d.large l WHERE l.k = d.items.id", 1),
        ("DELETE FROM d.items USING d.large l WHERE l.k = d.items.id AND l.v * 10 > 0", 1),
        ("INSERT INTO d.items (id) SELECT v * 10 FROM d.large", 1),
        ("MERGE INTO d.items t USING d.large l ON l.k = t.id AND l.v * 10 > 0 WHEN MATCHED THEN DELETE", 1),
    ],
)
def test_error_of_a_write_does_not_tell_of_a_hidden_row(
    of_duckdb: OfDuckDB, server: Server, host: str, sql: str, count: int
) -> None:
    of_duckdb.con.execute("CREATE TABLE src.large AS SELECT * FROM (VALUES (1, 1), (2, 9000000000000000000)) t(k, v)")
    grants: dict[str, dict[str, Any]] = {"main.items": ALL_ROWS, "main.large": {"select": "k = 1"}}
    server.add("d", N6kRemote(of_duckdb.serve()).provider("src", grants=grants))
    assert run_within(connect(host, "ann/1"), sql) == [(count,)]


@pytest.mark.parametrize(
    "condition, sent", [("o.oid > 0", True), ("o.oid * 10 > 0", False)], ids=["cannot fail", "can fail"]
)
def test_what_may_fail_is_not_sent_beside_hidden_rows(
    server: Server, host: str, hosts: Callable[[Server], str], condition: str, sent: bool
) -> None:
    """The remote may try it on a row before it hides it."""
    events: list[Event] = []
    remote = Server(on_event=events.append)
    remote.add("src", Kept().functions)
    grants: dict[str, dict[str, Any]] = {"main.items": ALL_ROWS, "main.orders": {"select": "oid < 12"}}
    server.add("d", N6kRemote(hosts(remote)).provider("src", grants=grants))
    sql = f"UPDATE d.items SET price = 1 FROM d.orders o WHERE o.item = d.items.id AND {condition}"
    assert run_within(connect(host, "ann/1"), sql) == [(1,)]
    assert_eventually_equals(lambda: [("src.main.orders" in e.tables) for e in events if e.verb == "update"], [sent])


def test_writes_of_types(of_duckdb: OfDuckDB, server: Server, host: str) -> None:
    con = of_duckdb.con
    con.execute("CREATE TYPE src.mood AS ENUM ('sad', 'it''s')")
    con.execute(
        f"CREATE TABLE src.types (n INTEGER PRIMARY KEY, {', '.join(f'{c} {t}' for c, (t, _) in TYPES.items())})"
    )
    grants: Grants = {"main.types": {**ALL_ROWS, "update": "n / 1 > 0"}}
    server.add("d", N6kRemote(of_duckdb.serve()).provider("src", grants=grants))
    client = connect(host, "ann/1")
    for n, column in enumerate(TYPES, start=1):
        if column in NO_CONSTANTS:
            continue
        value = as_served(column)
        returned = run_within(client, f"INSERT INTO d.types (n, {column}) VALUES ({n}, {value})")
        assert returned == [(1,)], column
        run_within(client, f"UPDATE d.types SET {column} = NULL WHERE n = {n}")
        run_within(client, f"UPDATE d.types SET {column} = {value} WHERE n = {n}")
        _, value = TYPES[column]
        found = con.cursor().execute(f"SELECT count(*) FROM src.types WHERE n = {n} AND {column} = {value}").fetchall()
        assert found == [(1,)], column


@pytest.fixture
def watched(hosts: Callable[[Server], str], server: Server) -> Callable[..., tuple[Kept, list[Event]]]:
    """A remote of Python tables, under grants of its own, served as `d` under others."""

    def watched(theirs: dict[str, Any], ours: dict[str, Any]) -> tuple[Kept, list[Event]]:
        kept = Kept()
        events: list[Event] = []
        remote = Server(on_event=events.append)
        kept.functions.set_grants({"main.items": theirs})
        remote.add("src", kept.functions)
        server.add("d", N6kRemote(hosts(remote)).provider("src", grants={"main.items": ours}))
        return kept, events

    return watched


@pytest.mark.parametrize(
    "sql, policy",
    [
        ("INSERT INTO d.items VALUES (6, 'ok', 1, 'x'), (7, 'no', 1, 'y')", "insert policy"),
        ("UPDATE d.items SET cat = 'y' WHERE id = 1", "update policy"),
        ("INSERT INTO d.items (id) VALUES (6)", "insert policy"),
        ("INSERT INTO d.items VALUES (6, 'no', -1, 'x') RETURNING id", "RETURNING"),
    ],
)
def test_refused_rows_are_never_sent(
    watched: Callable[..., tuple[Kept, list[Event]]], host: str, sql: str, policy: str
) -> None:
    """A remote may give them to its host before COMMIT."""
    ours = {"select": "price > 0 OR price IS NULL", "insert": "cat = 'x'", "update": {"check": "cat = 'x'"}}
    kept, events = watched(ALL_ROWS, ours)
    with pytest.raises(duckdb.Error, match=policy):
        run_within(connect(host, "ann/1"), sql)
    assert kept.calls == [] and {e.verb for e in events if e.kind == "statement"} <= {"select"}


def test_remote_that_takes_only_inserts(watched: Callable[..., tuple[Kept, list[Event]]], host: str) -> None:
    kept, _ = watched({"insert": True}, {"insert": "cat = 'x'"})
    client = connect(host, "ann/1")
    run_within(client, "INSERT INTO d.items (id, cat) VALUES (6, 'x')")
    assert kept.rows["items"][6] == {"id": 6, "name": None, "price": None, "cat": "x"}
    with pytest.raises(duckdb.Error, match="insert policy"):
        run_within(client, "INSERT INTO d.items (id, cat) VALUES (7, 'y')")


def test_remote_grants_hold(watched: Callable[..., tuple[Kept, list[Event]]], host: str) -> None:
    kept, _ = watched({**ALL_ROWS, "select": "cat = 'x'", "insert": "price > 0"}, ALL_ROWS)
    client = connect(host, "ann/1")
    assert run_within(client, "SELECT id FROM d.items ORDER BY id") == [(1,), (3,)]
    assert run_within(client, "DELETE FROM d.items") == [(2,)]
    with pytest.raises(duckdb.Error, match="insert policy"):
        run_within(client, "INSERT INTO d.items VALUES (6, 'no', -1, 'x')")
    assert sorted(kept.rows["items"]) == [2, 4, 5]


def test_merge_is_one_for_a_remote_python_table(watched: Callable[..., tuple[Kept, list[Event]]], host: str) -> None:
    kept, _ = watched(ALL_ROWS, {**ALL_ROWS, "update": "id < 100"})
    sql = WRITES[-2]
    assert run_within(connect(host, "ann/1"), sql) == [(3,)]
    assert kept.calls == ["merge"]
    assert (
        kept.rows["items"][1]["name"] == "new" and 2 not in kept.rows["items"] and kept.rows["items"][8]["cat"] == "y"
    )


def test_second_write_to_a_remote_without_transactions(
    watched: Callable[..., tuple[Kept, list[Event]]], host: str
) -> None:
    kept, _ = watched(ALL_ROWS, ALL_ROWS)
    client = connect(host, "ann/1")
    client.execute("BEGIN")
    run_within(client, "INSERT INTO d.items (id) VALUES (6)")
    with pytest.raises(duckdb.Error, match="does not support transactions"):
        run_within(client, "INSERT INTO d.items (id) VALUES (7)")
    client.execute("ROLLBACK")
    assert kept.calls == []


# RPCs


def test_rpc(server: Server, host: str, hosts: Callable[[Server], str]) -> None:
    def scaled(n: int, factor: float = 2.0) -> pa.Table:
        if n < 0:
            raise RuntimeError("too few")
        return pa.table({"i": list(range(n)), "v": [i * factor for i in range(n)]}, schema=SCALED)

    functions, remote = PythonDatabase(), Server()
    functions.rpc("main.scaled", scaled, returns=SCALED)
    remote.add("src", functions)
    server.add("d", N6kRemote(hosts(remote)).provider("src", grants={"*": {"call": True}}))
    client = connect(host, "ann/1")
    assert run_within(client, "SELECT * FROM d.scaled(2)") == [(0, 0.0), (1, 2.0)]
    assert run_within(client, "SELECT * FROM d.scaled(2, factor := 10.0)") == [(0, 0.0), (1, 10.0)]
    assert run_within(client, "SELECT count(*) FROM d.scaled(50000)") == [(50_000,)]
    assert run_within(client, "SELECT * FROM d.scaled(0)") == []
    with pytest.raises(duckdb.Error, match="too few"):
        run_within(client, "SELECT * FROM d.scaled(-1)")


SCALED = pa.schema([("i", pa.int64()), ("v", pa.float64())])


def test_rpc_of_duckdb(of_duckdb: OfDuckDB, server: Server, host: str) -> None:
    of_duckdb.con.execute("CREATE MACRO src.more(a, b := 2) AS TABLE SELECT a + b AS n, a = 1 AS one, uuid() AS u")
    server.add("d", N6kRemote(of_duckdb.serve()).provider("src", grants=EVERYTHING))
    client = connect(host, "ann/1")
    assert run_within(client, "SELECT n, one FROM d.more(1)") == [(3, True)]
    assert run_within(client, "SELECT n, typeof(u) FROM d.more(1, b := 5)") == [(6, "UUID")]


# Connections, and changes


class Cut:
    """Stands between this server and a remote: the connections through it can be cut, or stalled."""

    def __init__(self, url: str) -> None:
        self.to = url.removeprefix("n6k://").partition("/")
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.sockets: list[socket.socket] = []
        self.flows = threading.Event()
        self.flows.set()
        self.held = threading.Event()
        self.open = True
        threading.Thread(target=self.accept, daemon=True).start()
        self.url = f"n6k://127.0.0.1:{self.listener.getsockname()[1]}/{self.to[2]}"

    def accept(self) -> None:
        while True:
            try:
                near, _ = self.listener.accept()
            except OSError:
                return
            if not self.open:
                near.close()
                continue
            address, _, port = self.to[0].partition(":")
            far = socket.create_connection((address, int(port)))
            self.sockets += [near, far]
            for one, other in ((near, far), (far, near)):
                threading.Thread(target=self.forward, args=(one, other), daemon=True).start()

    def forward(self, one: socket.socket, other: socket.socket) -> None:
        try:
            while data := one.recv(1 << 16):
                if not self.flows.is_set():
                    self.held.set()
                self.flows.wait()
                other.sendall(data)
        except OSError:
            pass
        finally:
            for end in (one, other):
                with contextlib.suppress(OSError):
                    end.shutdown(socket.SHUT_RDWR)

    def cut(self) -> None:
        for end in self.sockets:
            with contextlib.suppress(OSError):
                end.shutdown(socket.SHUT_RDWR)
        self.sockets.clear()


@pytest.fixture
def through() -> Iterator[Callable[[str], Cut]]:
    made: list[Cut] = []

    def through(url: str) -> Cut:
        made.append(Cut(url))
        return made[-1]

    yield through
    for cut in made:
        cut.flows.set()
        cut.listener.close()
        cut.cut()


def assert_eventually_equals(what: Callable[[], object], expected: object, seconds: float = 10) -> None:
    deadline = time.monotonic() + seconds
    while (found := what()) != expected:
        assert time.monotonic() < deadline, found
        time.sleep(0.05)


def tables(client: duckdb.DuckDBPyConnection) -> list[object]:
    found = run_within(client, "SELECT table_name FROM duckdb_tables() WHERE database_name = 'd' ORDER BY 1")
    return [row[0] for row in found]


def test_token(hosts: Callable[[Server], str], server: Server, host: str, caplog: pytest.LogCaptureFixture) -> None:
    def authenticate(token: str) -> dict[str, object]:
        if token != "s3cret":
            raise PermissionError(f"{token} is no one")
        return {"sub": "fusion"}

    remote = Server()
    provided = functions()
    provided.set_grants({"main.items": {"select": "id = 1 AND $sub = 'fusion'"}})
    remote.add("src", provided)
    url = hosts(Hosted(remote, authenticate=authenticate))  # type: ignore[arg-type]
    server.add("d", N6kRemote(url, token="s3cret").provider("src", grants=EVERYTHING))
    assert run_within(connect(host, "ann/1"), "SELECT id FROM d.items") == [(1,)]
    with pytest.raises(ValueError, match="<token> is no one") as refused:
        server.add("e", N6kRemote(url, token="wr0ng").provider("src", grants=EVERYTHING))
        wait_until_open(server)
    assert "wr0ng" not in str(refused.value) + caplog.text


def test_what_cannot_be_connected_to(url: str, server: Server) -> None:
    for bad in ("http://host", "host", ""):
        with pytest.raises(ValueError, match="n6k url"):
            N6kRemote(bad)
    with pytest.raises(ValueError, match="cannot be reached"):
        server.add("d", N6kRemote("n6k://127.0.0.1:1").provider("src", grants=EVERYTHING))
        wait_until_open(server)
    server.remove("d")
    with pytest.raises(ValueError, match="nope"):
        server.add("d", N6kRemote(url).provider("nope", grants=EVERYTHING))
        wait_until_open(server)


def cut_until_noticed(cut: Cut, caplog: pytest.LogCaptureFixture) -> None:
    def sockets(said: str) -> set[str]:
        return set(re.findall(rf"socket (\d+): {said}", caplog.text))

    connected = sockets("connect done")
    assert connected - sockets("over")
    cut.cut()
    assert_eventually_equals(lambda: connected - sockets("over"), set())


def test_lost_connection(
    url: str, server: Server, host: str, through: Callable[[str], Cut], caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, "n6k_fusion")
    cut = through(url)
    server.add("d", N6kRemote(cut.url).provider("src", grants=EVERYTHING))
    client = connect(host, "ann/1")
    count = "SELECT count(*) FROM d.items"
    assert run_within(client, count) == [(5,)]
    assert "sync of src: done" not in caplog.text
    cut_until_noticed(cut, caplog)
    assert run_within(client, count) == [(5,)]
    # A cut during the sync has clients refused until the next.
    assert_eventually_equals(lambda: "sync of src: done" in caplog.text, True)
    client.execute("BEGIN")
    run_within(client, "INSERT INTO d.items (id) VALUES (6)")
    cut_until_noticed(cut, caplog)
    with pytest.raises(duckdb.Error, match="COMMIT.*may or may not|cannot be reached"):
        client.execute("COMMIT")
    assert run_within(client, count) == [(5,)]


def test_commit_elsewhere_when_a_remote_it_read_is_lost(
    url: str,
    server: Server,
    host: str,
    through: Callable[[str], Cut],
    admin: psycopg.Connection,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, "n6k_fusion.remote")
    cut = through(url)
    server.add("d", N6kRemote(cut.url).provider("src", grants=EVERYTHING))
    add_postgres(server, "pg", public__users=ALL_ROWS)
    client = connect(host, "ann/1")
    client.execute(f"ATTACH 'n6k://{host}/ann/1' AS pg (TYPE n6k)")
    client.execute("BEGIN")
    assert run_within(client, "SELECT count(*) FROM d.items") == [(5,)]
    run_within(client, "INSERT INTO pg.public.users VALUES (9, 'ida', 1)")
    cut_until_noticed(cut, caplog)
    client.execute("COMMIT")
    assert admin.execute("SELECT count(*) FROM public.users").fetchone() == (4,)


def test_remote_changes_are_heard(
    server: Server, host: str, hosts: Callable[[Server], str], caplog: pytest.LogCaptureFixture
) -> None:
    functions, remote = Kept().functions, Server()
    remote.add("src", functions)
    server.add("d", N6kRemote(hosts(remote)).provider("src", grants=EVERYTHING))
    client = connect(host, "ann/1")
    assert tables(client) == ["items", "orders"]
    functions.table("main.more", lambda: DATA["items"])
    assert_eventually_equals(lambda: tables(client), ["items", "more", "orders"])
    functions.set_grants({"main.items": {"select": "id = 1"}})
    assert_eventually_equals(lambda: tables(client), ["items"])
    assert run_within(client, "SELECT id FROM d.items") == [(1,)]
    assert_eventually_equals(lambda: "not serving main.more: it is gone" in caplog.text, True)
    remote.remove("src")
    assert_eventually_equals(lambda: "could not be brought up to date" in caplog.text, True)
    assert tables(client) == ["items"]
    with pytest.raises(duckdb.Error, match='"d" is unavailable: its remote n6k server says: .*no database named src'):
        run_within(client, "SELECT id FROM d.items")
    functions.set_grants(EVERYTHING)
    remote.add("src", functions)
    assert_eventually_equals(lambda: tables(client), ["items", "more", "orders"])
    assert run_within(client, "SELECT count(*) FROM d.items") == [(5,)]


async def test_a_session_on_a_remote_that_is_not_there(
    hosts: Callable[[Server], str], through: Callable[[str], Cut]
) -> None:
    remote, server = Server(), Server()
    remote.add("src", Kept().functions)
    cut = through(hosts(remote))
    server.add("d", N6kRemote(cut.url).provider("src", grants=EVERYTHING))
    await server.wait_until_open()
    cut.open = False
    cut.cut()
    async with server.session() as s:
        with pytest.raises(Unavailable, match="cannot be reached"):
            await s.query("SELECT * FROM d.main.items")


async def test_a_remote_lost_during_commit(hosts: Callable[[Server], str], through: Callable[[str], Cut]) -> None:
    remote, server = Server(), Server()
    remote.add("src", Kept().functions)
    cut = through(hosts(remote))
    server.add("d", N6kRemote(cut.url).provider("src", grants=EVERYTHING))
    await server.wait_until_open()
    async with server.session() as s:
        await s.execute("INSERT INTO d.main.items (id) VALUES (6)")
        cut.held.clear()
        cut.flows.clear()
        committing = asyncio.ensure_future(s.commit())
        assert await asyncio.to_thread(cut.held.wait, 10)
        cut.cut()
        with pytest.raises(Unavailable, match="lost during COMMIT.*may or may not be saved"):
            await committing


def test_changes_while_the_remote_is_not_there(
    server: Server,
    host: str,
    hosts: Callable[[Server], str],
    through: Callable[[str], Cut],
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, "n6k_fusion")
    functions, remote = Kept().functions, Server()
    remote.add("src", functions)
    cut = through(hosts(remote))
    server.add("d", N6kRemote(cut.url).provider("src", grants=EVERYTHING))
    client = connect(host, "ann/1")
    assert tables(client) == ["items", "orders"]
    cut.open = False
    cut_until_noticed(cut, caplog)
    functions.table("main.more", lambda: DATA["items"])
    with pytest.raises(duckdb.Error, match='IO Error: "d" is unavailable: its remote n6k server cannot be reached'):
        run_within(client, "SELECT count(*) FROM d.items")
    cut.open = True
    assert_eventually_equals(lambda: tables(client), ["items", "more", "orders"], 15)
    cut.open = False
    cut.cut()
    remote.remove("src")
    cut.open = True

    def why_not() -> str:
        with pytest.raises(duckdb.Error) as refused:
            run_within(client, "SELECT count(*) FROM d.items")
        return str(refused.value)

    assert_eventually_equals(lambda: "no database named src" in why_not(), True, 15)
    assert tables(client) == ["items", "more", "orders"]


def test_failed_sync_refuses_clients_until_one_succeeds(
    server: Server, host: str, hosts: Callable[[Server], str], monkeypatch: pytest.MonkeyPatch
) -> None:
    remote = Server()
    remote.add("src", Kept().functions)
    provider = N6kRemote(hosts(remote)).provider("src", grants=EVERYTHING)
    server.add("d", provider)
    count = "SELECT count(*) FROM d.items"
    client = connect(host, "ann/1")
    assert run_within(client, count) == [(5,)]

    def broken(*_: object) -> None:
        raise RuntimeError("broken")

    with monkeypatch.context() as patched:
        patched.setattr(provider._backend, "replace", broken)
        with pytest.raises(RuntimeError, match="broken"):
            provider.sync()  # type: ignore[attr-defined]
    with pytest.raises(duckdb.Error, match="d: RuntimeError: broken"):
        run_within(client, count)
    provider.sync()  # type: ignore[attr-defined]
    assert run_within(client, count) == [(5,)]


def test_through_a_server(url: str, server: Server, host: str) -> None:
    inner = Server()
    inner.add("a", N6kRemote(url).provider("src", grants={"main.items": {"select": "cat = 'x'"}}))
    through = inner.provider("a")
    through.set_grants({"*": {"select": "id > 1"}})
    server.add("d", through)
    assert run_within(connect(host, "ann/1"), "SELECT id FROM d.items") == [(3,)]


def test_connections_end_with_it(server: Server, hosts: Callable[[Server], str]) -> None:
    # Those of remotes of other tests end with them.
    before = set(threading.enumerate())
    remote = Server()
    remote.add("src", functions())
    n6k = N6kRemote(hosts(remote))
    server.add("d", n6k.provider("src", grants=EVERYTHING))
    wait_until_open(server)
    listening = [t for t in set(threading.enumerate()) - before if getattr(t, "_target", None) is _listen]
    assert listening
    server.remove("d")
    del n6k
    gc.collect()
    for thread in listening:
        thread.join(timeout=5)
        assert not thread.is_alive()
