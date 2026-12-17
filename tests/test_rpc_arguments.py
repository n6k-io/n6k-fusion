"""What an RPC's function is given for the arguments of a client's call."""

import math
from collections.abc import Callable
from datetime import UTC, date, datetime, time
from typing import Annotated, Any, Optional
from uuid import UUID

import duckdb
import pyarrow as pa
import pytest
from helpers import AWKWARD, run_within
from n6k_fusion import PythonDatabase

NOTHING = pa.schema([pa.field("x", pa.int64())])
ID = UUID("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")
REQUIRED = object()

Ask = Callable[[str], object]


@pytest.fixture
def serve(database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection) -> Callable[..., Ask]:
    """Serves ``db.f(x)``, whose ``x`` is of a type, and gives what it got for SQL."""

    def serve(annotation: object, default: object = REQUIRED) -> Ask:
        got: list[object] = []

        def f(x):  # type: ignore[no-untyped-def]
            got.append(x)
            return NOTHING.empty_table()

        f.__annotations__["x"] = annotation
        if default is not REQUIRED:
            f.__defaults__ = (default,)
        database.rpc("main.f", f, returns=NOTHING)
        client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")

        def ask(sql: str) -> object:
            run_within(client, f"SELECT * FROM db.f({sql})")
            return got.pop()

        return ask

    return serve


VALUES: list[tuple[object, str, object]] = [
    (bool, "true", True),
    (int, "-9223372036854775808", -(2**63)),
    (float, "1.5", 1.5),
    (float, "2", 2.0),
    (str, "'a'", "a"),
    (date, "DATE '2024-02-29'", date(2024, 2, 29)),
    (time, "TIME '12:34:56.789012'", time(12, 34, 56, 789012)),
    (datetime, "TIMESTAMP '2024-02-29 12:34:56.7'", datetime(2024, 2, 29, 12, 34, 56, 700000)),
    (datetime, "DATE '2024-02-29'", datetime(2024, 2, 29)),
    (UUID, f"'{ID}'::UUID", ID),
    (list[int], "[1, -2]", [1, -2]),
    (list[int], "[]::BIGINT[]", []),
    (list[float], "[1.5, 2, 1e300, 'inf'::DOUBLE]", [1.5, 2.0, 1e300, math.inf]),
    (list[bool], "[true, false]", [True, False]),
    (list[date], "[DATE '2024-02-29']", [date(2024, 2, 29)]),
    (list[time], "[TIME '01:02:03']", [time(1, 2, 3)]),
    (list[datetime], "[TIMESTAMP '2024-02-29 12:34:56']", [datetime(2024, 2, 29, 12, 34, 56)]),
    (list[UUID], f"['{ID}'::UUID]", [ID]),
    (list[str | None], "['a', NULL, 'NULL', 'null', '']", ["a", None, "NULL", "null", ""]),
    (int | None, "NULL", None),
    (Optional[int], "3", 3),  # noqa: UP045
    (Annotated[int, "a note"], "3", 3),
    (Annotated[list[int] | None, "a note"], "[3]", [3]),
    ("list[int]", "[3]", [3]),
    (Any, "NULL", None),
    (Any, "'a'", "a"),
    (Any, "7", 7),
    (Any, "DATE '2024-02-29'", "2024-02-29"),
]


@pytest.mark.parametrize("has_default", [False, True], ids=["required", "with a default"])
@pytest.mark.parametrize("annotation, sql, expected", VALUES, ids=lambda v: str(v))
def test_value(serve: Callable[..., Ask], annotation: object, sql: str, expected: object, has_default: bool) -> None:
    """The client casts what a parameter without a default gets, and sends the rest as it is."""
    ask = serve(annotation, None) if has_default else serve(annotation)
    found = ask(sql)
    assert found == expected and type(found) is type(expected)


HARD = [
    *AWKWARD,
    "",
    " ",
    " a ",
    "a, b",
    "a,b",
    "[a]",
    "], [",
    "{x: 1}",
    "a=b",
    "(a)",
    "NULL",
    '"',
    'a"b',
    "\\",
    "\\\\'",
    "é☃",
]


@pytest.mark.parametrize("has_default", [False, True], ids=["required", "with a default"])
def test_list_of_text_comes_whole(serve: Callable[..., Ask], has_default: bool) -> None:
    ask = serve(list[str], None) if has_default else serve(list[str])

    def quoted(text: str) -> str:
        return "'" + text.replace("'", "''") + "'"

    assert ask(f"[{', '.join(map(quoted, HARD))}]") == HARD
    for text in HARD:
        assert ask(f"[{quoted(text)}]") == [text]
        assert ask(f"[{quoted(text)}, 'x', {quoted(text)}]") == [text, "x", text]


@pytest.mark.parametrize(
    "annotation, default, sql",
    [
        (int, 1, "'a'"),
        (int, 1, "'5'"),
        (int, 1, "1.5"),
        (int, 1, "true"),
        (int, 1, "9223372036854775808"),
        (int, 1, "NULL"),
        (int, REQUIRED, "NULL"),
        (float, 1.0, "'a'"),
        (bool, True, "1"),
        (str, "a", "1"),
        (date, date(2024, 1, 1), "'tomorrow'"),
        (date, date(2024, 1, 1), "TIMESTAMP '2024-02-29 12:00:00'"),
        (date, REQUIRED, "'infinity'::DATE"),
        (date, REQUIRED, "DATE '0044-03-15 (BC)'"),
        (time, REQUIRED, "TIME '24:00:00'"),
        (datetime, datetime(2024, 1, 1), "TIMESTAMPTZ '2024-02-29 12:00:00+05'"),
        (datetime, datetime(2024, 1, 1), "'2024-02-29 12:00:00.123456789'::TIMESTAMP_NS"),
        (UUID, ID, "'x'"),
        (list[int], [1], "['a']"),
        (list[int], [1], "[1.5]"),
        (list[int], [1], "[1, NULL]"),
        (list[int], [1], "3"),
        (list[int], [1], "'1, 2'"),
        (list[int], [1], "[[1], [2]]"),
        (list[bool], [True], "['yes']"),
    ],
    ids=str,
)
def test_wrong_value_is_refused(serve: Callable[..., Ask], annotation: object, default: object, sql: str) -> None:
    with pytest.raises(duckdb.Error, match="main.f: x: "):
        serve(annotation, default)(sql)


@pytest.mark.parametrize(
    "annotation, default, listed",
    [
        (date, date(2024, 1, 2), "DATE '2024-01-02'"),
        (time, time(1, 2, 3), "TIME '01:02:03'"),
        (datetime, datetime(2024, 1, 2, 3), "TIMESTAMP '2024-01-02 03:00:00'"),
        (UUID, ID, f"'{ID}'::UUID"),
        (list[str], ["a'b", "c"], "['a''b', 'c']"),
        (float, math.inf, "'inf'::DOUBLE"),
        (int | None, None, "NULL"),
    ],
    ids=str,
)
def test_default(serve: Callable[..., Ask], annotation: object, default: object, listed: str) -> None:
    from n6k_fusion._arguments import sql_literal

    assert sql_literal(default) == listed
    duckdb.connect().execute(f"SELECT {listed}")
    assert serve(annotation, default)("") == default


def test_types_are_listed(serve: Callable[..., Ask], client: duckdb.DuckDBPyConnection) -> None:
    serve(list[datetime])
    sql = "SELECT parameter_types FROM duckdb_functions() WHERE database_name = 'db' AND function_name = 'f'"
    assert client.execute(sql).fetchall() == [(["TIMESTAMP[]"],)]


@pytest.mark.parametrize("annotation", [bytes, int | str, list, list[list[int]], list[Any], dict[str, int], None])
def test_other_types_are_refused(database: PythonDatabase, annotation: object) -> None:
    def f(x):  # type: ignore[no-untyped-def]
        return NOTHING.empty_table()

    f.__annotations__["x"] = annotation
    with pytest.raises(ValueError, match="main.f: parameter 'x'"):
        database.rpc("main.f", f, returns=NOTHING)


def test_default_that_has_no_literal_is_refused(database: PythonDatabase) -> None:
    def f(x: datetime = datetime(2024, 1, 1, tzinfo=UTC)) -> pa.Table:
        return NOTHING.empty_table()

    with pytest.raises(ValueError, match="no SQL literal"):
        database.rpc("main.f", f, returns=NOTHING)
