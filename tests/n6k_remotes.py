"""What the tests of ``N6kRemote`` share: the remotes, and what they serve."""

import math
import socket
import threading
import time
from collections.abc import Callable
from contextlib import closing

import duckdb
import pyarrow as pa
from helpers import ITEMS, free_port
from n6k_fusion import PythonDatabase, Rows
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


ALL_ROWS = {"select": True, "insert": True, "update": True, "delete": True}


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


def nan_comparable(rows: list[tuple[object, ...]]) -> list[tuple[object, ...]]:
    """NaN is not equal to itself."""
    return [tuple("nan" if isinstance(v, float) and math.isnan(v) else v for v in row) for row in rows]


def assert_eventually_equals(what: Callable[[], object], expected: object, seconds: float = 10) -> None:
    deadline = time.monotonic() + seconds
    while (found := what()) != expected:
        assert time.monotonic() < deadline, found
        time.sleep(0.05)
