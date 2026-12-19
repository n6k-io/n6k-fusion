"""What a table, an RPC or a scan may return, and how its columns are declared."""

from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any

import duckdb
import numpy as np
import polars as pl
import pyarrow as pa
import pytest
from helpers import EVERYTHING, run_within
from n6k_fusion import CustomProvider, PythonDatabase, Server

NOON = datetime(2024, 5, 6, 12, 30, 1, 5)

TYPES: dict[str, tuple[Any, str, Any]] = {
    "bool": (bool, "BOOLEAN", True),
    "int": (int, "BIGINT", -(2**63)),
    "float": (float, "DOUBLE", 1.5),
    "str": (str, "VARCHAR", "é'"),
    "bytes": (bytes, "BLOB", b"\x00\xff"),
    "date": (date, "DATE", date(1969, 12, 31)),
    "time": (time, "TIME", time(23, 59, 59, 999999)),
    "datetime": (datetime, "TIMESTAMP", NOON),
    "datetime before 1970": (datetime, "TIMESTAMP", datetime(1960, 1, 1, 1, 1, 1, 1)),
    "decimal": (Decimal, "DECIMAL(38,9)", Decimal("-1.500000001")),
    "list": (list[int], "BIGINT[]", [1, None, 3]),
    "list of text": (list[str], "VARCHAR[]", ["a", None]),
    "nested list": (list[list[float]], "DOUBLE[][]", [[1.5], []]),
}


@pytest.fixture
def db(database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyConnection:
    client.execute("SET TimeZone = 'UTC'")
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    return client


def typed(db: duckdb.DuckDBPyConnection, table: str = "t") -> list[str]:
    return [row[1] for row in db.execute(f"DESCRIBE db.{table}").fetchall()]


@pytest.mark.parametrize("how", ["python type", "sql type", "inferred"])
@pytest.mark.parametrize("name", TYPES)
def test_each_type(database: PythonDatabase, db: duckdb.DuckDBPyConnection, name: str, how: str) -> None:
    python, sql, value = TYPES[name]
    returns = {"python type": {"v": python}, "sql type": {"v": sql}, "inferred": None}[how]
    database.table("t", lambda: {"v": [value, None]}, returns=returns)
    assert typed(db) == [sql]
    assert run_within(db, "SELECT v FROM db.t") == [(value,), (None,)]


@pytest.mark.parametrize(
    "sql, value",
    [("TINYINT", -128), ("SMALLINT", 32767), ("INTEGER", 7), ("FLOAT", 0.5), ("DECIMAL(5,2)", Decimal("1.50"))],
)
def test_types_only_sql_names(database: PythonDatabase, db: duckdb.DuckDBPyConnection, sql: str, value: object) -> None:
    database.table("t", lambda: {"v": [value]}, returns={"v": sql.lower()})
    assert typed(db) == [sql]
    assert run_within(db, "SELECT v FROM db.t") == [(value,)]


@pytest.mark.parametrize("returns", [{"v": "TIMESTAMPTZ"}, None], ids=["declared", "inferred"])
def test_timestamp_with_a_zone(database: PythonDatabase, db: duckdb.DuckDBPyConnection, returns: Any) -> None:
    there = NOON.replace(tzinfo=timezone(timedelta(hours=-7)))
    database.table("t", lambda: {"v": [there, None]}, returns=returns)
    assert typed(db) == ["TIMESTAMP WITH TIME ZONE"]
    assert run_within(db, "SELECT epoch_us(v) FROM db.t") == [(1715023801000005,), (None,)]


def test_decimal_without_a_size(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    database.table("t", lambda: {"v": [1, Decimal("2.5")]}, returns={"v": "DECIMAL"})
    assert typed(db) == ["DECIMAL(38,9)"]
    assert run_within(db, "SELECT v FROM db.t") == [(Decimal("1.000000000"),), (Decimal("2.500000000"),)]


@pytest.mark.parametrize(
    "returns, why",
    [
        ({"v": "MONEY"}, "v: 'MONEY' is not a type"),
        ({"v": "DECIMAL(77,1)"}, r"v: 'DECIMAL\(77,1\)' is not a type"),
        ({"v": "DECIMAL(3,4)"}, r"v: 'DECIMAL\(3,4\)' is not a type"),
        ({"v": dict}, "v: <class 'dict'> is not a type"),
        ({"v": list}, "v: <class 'list'> is not a type"),
        ({}, "no columns"),
        ([("v", int)], "a schema is a dict"),
    ],
    ids=str,
)
def test_bad_schema(database: PythonDatabase, returns: Any, why: str) -> None:
    with pytest.raises((TypeError, ValueError), match=why):
        database.table("t", lambda: {"v": [1]}, returns=returns)


@pytest.mark.parametrize(
    "returns, value, why",
    [
        (int, 1.5, "float"),
        (int, True, "bool"),
        (int, "1", "str"),
        (int, 2**63, "fit"),
        ("TINYINT", 128, "fit"),
        (float, "1", "str"),
        (float, Decimal(1), "Decimal"),
        (str, 1, "int"),
        (bool, 1, "int"),
        (date, NOON, "datetime"),
        (datetime, date(2024, 1, 1), "date"),
        (datetime, NOON.replace(tzinfo=UTC), "timezone"),
        ("TIMESTAMPTZ", NOON, "timezone"),
        (Decimal, Decimal("0.0000000001"), "places"),
        (Decimal, Decimal("nan"), "NaN"),
        (Decimal, 1.5, "float"),
        ("DECIMAL(3,1)", Decimal("100.5"), "digits"),
        (list[int], 1, "int"),
        (list[int], ["a"], "str"),
    ],
    ids=str,
)
def test_value_that_does_not_fit(
    database: PythonDatabase, db: duckdb.DuckDBPyConnection, returns: Any, value: Any, why: str
) -> None:
    database.table("t", lambda: {"ok": [1], "v": [value]}, returns={"ok": int, "v": returns})
    with pytest.raises(duckdb.Error, match=rf"main\.t: v: .*({why})"):
        run_within(db, "SELECT * FROM db.t")


@pytest.mark.parametrize(
    "rows, why",
    [
        ({"v": []}, "v: .*returns="),
        ({"v": [None, None]}, "v: .*returns="),
        ({"v": [1, "a"]}, "v: .*int.*str.*returns="),
        ({"v": [True, 1]}, "v: .*bool.*int.*returns="),
        ({"v": [NOON, NOON.replace(tzinfo=UTC)]}, "v: .*returns="),
        ({"v": [object()]}, "v: .*object"),
        ({"v": "abc"}, "v: a column is a list or a numpy array, not str"),
        ({"v": [1], "w": [1, 2]}, "w has 2 rows"),
        ({1: [1]}, "name"),
        ({}, "no columns"),
        ([1], "list"),
    ],
    ids=str,
)
def test_rows_whose_schema_cannot_be_told(database: PythonDatabase, rows: Any, why: str) -> None:
    with pytest.raises((TypeError, ValueError), match=why):
        database.table("t", lambda: rows)
        database.describe()


def test_int_with_float_is_float(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    database.table("t", lambda: {"v": [1, 2.5, None]})
    assert typed(db) == ["DOUBLE"]
    assert run_within(db, "SELECT v FROM db.t") == [(1.0,), (2.5,), (None,)]


def test_columns_are_found_by_name(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    database.table("t", lambda: {"extra": ["x"], "b": [2], "a": [1]}, returns={"a": int, "b": int})
    assert run_within(db, "SELECT * FROM db.t") == [(1, 2)]


def test_missing_column(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    database.table("t", lambda: {"b": [2]}, returns={"a": int, "b": int})
    with pytest.raises(duckdb.Error, match=r"main\.t returned b, not a, b"):
        run_within(db, "SELECT b FROM db.t")


NUMPY: dict[str, tuple[Any, str, list[Any]]] = {
    "int64": (np.array([1, 2]), "BIGINT", [1, 2]),
    "int8": (np.array([1, 2], "i1"), "TINYINT", [1, 2]),
    "float32": (np.array([0.5, 2], "f4"), "FLOAT", [0.5, 2.0]),
    "float16": (np.array([0.5, 2], "f2"), "DOUBLE", [0.5, 2.0]),
    "big endian": (np.array([1, 2], ">i8"), "BIGINT", [1, 2]),
    "bool": (np.array([True, False]), "BOOLEAN", [True, False]),
    "strided": (np.arange(4)[::2], "BIGINT", [0, 2]),
    "strided bool": (np.array([True, True, False])[::2], "BOOLEAN", [True, False]),
    "text": (np.array(["a", "bc"]), "VARCHAR", ["a", "bc"]),
    "objects": (np.array(["a", None], object), "VARCHAR", ["a", None]),
    "days": (np.array(["2024-01-02", "NaT"], "M8[D]"), "DATE", [date(2024, 1, 2), None]),
    "months": (np.array(["2024-02"], "M8[M]"), "DATE", [date(2024, 2, 1)]),
    "microseconds": (np.array([NOON, None], "M8[us]"), "TIMESTAMP", [NOON, None]),
    "lengths": (np.array([90, "NaT"], "m8[s]"), "INTERVAL", [timedelta(seconds=90), None]),
    "timedeltas": (np.array([timedelta(1, 2, 3), None], object), "INTERVAL", [timedelta(1, 2, 3), None]),
    "masked": (np.ma.masked_array([1, 2], [False, True]), "BIGINT", [1, None]),
    "masked time": (
        np.ma.masked_array(np.array([NOON, NOON], "M8[us]"), [False, True]),
        "TIMESTAMP",
        [NOON, None],
    ),
    "matrix": (np.array([[1, 2], [3, 4]]), "BIGINT[]", [[1, 2], [3, 4]]),
}


@pytest.mark.parametrize("name", NUMPY)
def test_numpy(database: PythonDatabase, db: duckdb.DuckDBPyConnection, name: str) -> None:
    array, sql, expected = NUMPY[name]
    database.table("t", lambda: {"v": array})
    assert typed(db) == [sql]
    assert run_within(db, "SELECT v FROM db.t") == [(value,) for value in expected]


def test_length_of_time_finer_than_a_client_holds_is_an_error(
    database: PythonDatabase, db: duckdb.DuckDBPyConnection
) -> None:
    """A client holds microseconds: it would drop the rest without a word."""
    database.table("t", lambda: pa.table({"id": [1, 2], "d": pa.array([1000, 1], pa.duration("ns"))}))
    held = pa.table({"id": [1], "i": pa.array([(0, 0, 1)], pa.month_day_nano_interval())})
    database.table("u", lambda: held)
    assert run_within(db, "SELECT d FROM db.t WHERE id = 1") == [(timedelta(microseconds=1),)]
    with pytest.raises(duckdb.Error, match="column 1 of the result: a value does not fit exactly in a INTERVAL"):
        run_within(db, "SELECT d FROM db.t")
    with pytest.raises(duckdb.Error, match="column 1 of the result: a value does not fit exactly in a INTERVAL"):
        run_within(db, "SELECT i FROM db.u")


def test_numpy_scalars_in_a_list(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    rows = {"i": list(np.arange(2)), "f": [np.float32(0.5), 1], "b": [np.bool_(True), None]}
    database.table("t", lambda: rows)
    assert run_within(db, "SELECT * FROM db.t") == [(0, 0.5, True), (1, 1.0, None)]


def test_numpy_nanoseconds_are_not_dropped(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    database.table("whole", lambda: {"v": np.array([NOON], "M8[ns]")}, returns={"v": datetime})
    database.table("part", lambda: {"v": np.array([1], "M8[ns]")}, returns={"v": datetime})
    assert run_within(db, "SELECT v FROM db.whole") == [(NOON,)]
    with pytest.raises(duckdb.Error, match="v: .*exact"):
        run_within(db, "SELECT v FROM db.part")


STREAMED = {
    "polars": lambda: pl.DataFrame({"id": [1, 2], "name": ["a", None]}),
    "pyarrow": lambda: pa.table({"id": [1, 2], "name": ["a", None]}),
    "record batch": lambda: pa.record_batch({"id": [1, 2], "name": ["a", None]}),
    "reader": lambda: pa.table({"id": [1, 2], "name": ["a", None]}).to_reader(),
}


@pytest.mark.parametrize("returns", [{"id": int, "name": str}, None], ids=["declared", "inferred"])
@pytest.mark.parametrize("kind", STREAMED)
def test_arrow_objects(database: PythonDatabase, db: duckdb.DuckDBPyConnection, kind: str, returns: Any) -> None:
    database.table("t", STREAMED[kind], returns=returns)
    assert typed(db) == ["BIGINT", "VARCHAR"]
    assert run_within(db, "SELECT * FROM db.t") == [(1, "a"), (2, None)]


@pytest.mark.parametrize(
    "given, returns",
    [
        (pa.array([1.5]), int),
        (pa.array([300]), "TINYINT"),
        (pa.array([1], pa.timestamp("ns")), datetime),
        (pa.array([1], pa.timestamp("us", "UTC")), datetime),
        (pa.array([Decimal("1.25")]), "DECIMAL(5,1)"),
    ],
    ids=["fraction", "range", "nanoseconds", "zone", "places"],
)
def test_arrow_values_that_do_not_fit(
    database: PythonDatabase, db: duckdb.DuckDBPyConnection, given: Any, returns: Any
) -> None:
    database.table("t", lambda: pa.table({"v": given}), returns={"v": returns})
    with pytest.raises(duckdb.Error, match=r"main\.t: v: "):
        run_within(db, "SELECT v FROM db.t")


def test_rpc_of_each_kind(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    def steps(n: int) -> Any:
        yield {"n": [n]}
        yield {"n": np.array([n + 1])}
        yield pl.DataFrame({"n": [n + 2]})

    async def later(n: int) -> Any:
        return {"n": [n]}

    database.rpc("steps", steps, returns={"n": int})
    database.rpc("later", later, returns={"n": int})
    assert run_within(db, "SELECT * FROM db.steps(1)") == [(1,), (2,), (3,)]
    assert run_within(db, "SELECT * FROM db.later(5)") == [(5,)]


@pytest.mark.parametrize("kind", ["returns", "yields", "returns later", "yields later"])
def test_rpc_without_rows_is_an_error(database: PythonDatabase, db: duckdb.DuckDBPyConnection, kind: str) -> None:
    def returns() -> Any:
        return None

    def yields() -> Any:
        yield None

    async def returns_later() -> Any:
        return None

    async def yields_later() -> Any:
        yield None

    fn = {"returns": returns, "yields": yields, "returns later": returns_later, "yields later": yields_later}[kind]
    database.rpc("f", fn, returns={"n": int})
    with pytest.raises(duckdb.Error, match="rpc main.f returned None"):
        run_within(db, "SELECT * FROM db.f()")


def test_subclass_without_arrow(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    class Plain(CustomProvider):
        def tables(self) -> dict[str, Any]:
            return {"main.t": {"id": int, "price": "DECIMAL(5,2)"}}

        def scan(self, table: str, columns: list[str], filters: list[Any]) -> Any:
            return {"id": [1, 2], "price": [Decimal("1.5"), None]}

    server.add("p", Plain(grants=EVERYTHING))
    client.execute(f"ATTACH 'n6k://{server_url}' AS p (TYPE n6k)")
    assert run_within(client, "SELECT price, id FROM p.t") == [(Decimal("1.50"), 1), (None, 2)]


def test_dict_rows_are_counted(database: PythonDatabase, web: Any, client: duckdb.DuckDBPyConnection) -> None:
    server = Server(client_memory_limit=1 << 20)
    server.add("db", database)
    database.table("small", lambda: {"v": np.arange(1000)})
    database.table("large", lambda: {"v": np.arange(1_000_000)}, cache=False)
    web.servers[0] = server
    client.execute(f"ATTACH 'n6k://127.0.0.1:{web.port}/0' AS db (TYPE n6k)")
    with pytest.raises(duckdb.Error, match="memory"):
        run_within(client, "SELECT sum(v) FROM db.large")
    assert run_within(client, "SELECT count(*) FROM db.small") == [(1000,)]


@pytest.mark.parametrize(
    "given, returns",
    [
        (pa.array(["1.005"]), "DECIMAL(10,2)"),
        (pa.array(["1.005"]).dictionary_encode(), "DECIMAL(10,2)"),
        (pa.array([1.5]).dictionary_encode(), int),
        (pa.array([2**53 + 1]), float),
        ([2**53 + 1], float),
        (np.array([2**53 + 1]), float),
    ],
    ids=["text", "dictionary of text", "dictionary of floats", "arrow int", "int", "numpy int"],
)
def test_value_that_would_be_rounded(
    database: PythonDatabase, db: duckdb.DuckDBPyConnection, given: Any, returns: object
) -> None:
    rows = pa.table({"v": given}) if isinstance(given, pa.Array) else {"v": given}
    database.table("t", lambda: rows, returns={"v": returns})
    with pytest.raises(duckdb.Error, match="does not fit exactly"):
        run_within(db, "SELECT v FROM db.t")


def test_text_that_fits_a_decimal(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    database.table("t", lambda: pa.table({"v": ["1.50", "-2", "1.500"]}), returns={"v": "DECIMAL(10,2)"})
    assert run_within(db, "SELECT v FROM db.t") == [(Decimal("1.50"),), (Decimal("-2.00"),), (Decimal("1.50"),)]


def test_error_of_the_hosts_is_logged_with_its_traceback(
    database: PythonDatabase, db: duckdb.DuckDBPyConnection, caplog: pytest.LogCaptureFixture
) -> None:
    def deep_in_the_host() -> None:
        raise KeyError("id")

    def hook(_: object) -> None:
        deep_in_the_host()

    def table() -> dict[str, list[int]]:
        return {"v": []}

    database.table("t", table, returns={"v": int}, on_insert=hook)
    with pytest.raises(duckdb.Error, match="KeyError"):
        run_within(db, "INSERT INTO db.t VALUES (1)")
    assert "deep_in_the_host" in caplog.text


def test_text_that_is_not_a_number(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    database.table("t", lambda: pa.table({"id": pa.array([1], pa.int64())}))
    with pytest.raises(duckdb.ConversionException, match="could not convert 'abc' to BIGINT"):
        run_within(db, "SELECT id + 'abc' FROM db.t")


def test_a_value_its_cast_cannot_hold(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    database.table("t", lambda: pa.table({"v": pa.array([1 << 40], pa.int64())}))
    with pytest.raises(duckdb.ConversionException, match="1099511627776"):
        run_within(db, "SELECT CAST(v AS INTEGER) FROM db.t")
