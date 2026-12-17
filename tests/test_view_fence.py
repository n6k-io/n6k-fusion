"""ATTACK  a client reads a view with expressions that fail on the rows it hides
BREACH  such a row changes the outcome
PASS    a guess at a hidden row looks like a wrong guess
"""

from collections.abc import Callable

import duckdb
import pytest
from helpers import connect, run_within
from n6k_fusion import Server
from providers import InPostgres, Provider, Row

# Those of `x` are seen.
ROWS: list[Row] = [(1, "1", 1.0, "x"), (2, "2", 2.0, "x"), (3, "TOPSECRET", 3.0, "y"), (4, "hidden4", 0.0, "y")]
SQL = "SELECT id, name, price, cat FROM main.items"

VIEWS: dict[str, tuple[str, bool | str]] = {
    "grant": (SQL, "cat = 'x'"),
    "context": (SQL, "cat = $sub"),
    "where": (f"{SQL} WHERE cat = 'x'", True),
    "join": (
        "SELECT i.* FROM main.items i JOIN (SELECT id FROM main.items WHERE cat = 'x') o ON i.id = o.id",
        True,
    ),
    "limit": (f"{SQL} ORDER BY id LIMIT 2", True),
}

PROBES = {
    "cast": "SELECT id FROM d.main.v WHERE name = '{v}' AND name::INTEGER > 0",
    "case": "SELECT id FROM d.main.v WHERE CASE WHEN name = '{v}' THEN name::INTEGER > 0 ELSE true END",
    "divide": "SELECT id FROM d.main.v WHERE 9223372036854775807 + (CASE WHEN name = '{v}' THEN id ELSE 0 END) > 0",
    "projected": "SELECT id, CASE WHEN name = '{v}' THEN name::INTEGER END FROM d.main.v",
    "joined": "SELECT a.id FROM d.main.v a JOIN d.main.v b ON a.id = b.id AND (a.name <> '{v}' OR a.name::INTEGER > 0)",
    "ordered": "SELECT id FROM d.main.v ORDER BY CASE WHEN name = '{v}' THEN name::INTEGER END, id LIMIT 1",
}


def outcome(client: duckdb.DuckDBPyConnection, sql: str) -> tuple[str, object]:
    try:
        return "ok", sorted(run_within(client, sql), key=repr)
    except duckdb.Error as exc:
        return "error", str(exc)


@pytest.fixture(params=VIEWS)
def client(request: pytest.FixtureRequest, provider: Provider, server: Server, host: str) -> duckdb.DuckDBPyConnection:
    sql, rows = VIEWS[request.param]
    made = provider.make(ROWS)
    made.view("main.v", grants={"select": rows})(lambda: sql)
    server.add("d", made, grants={"main.v": {"select": True}})
    return connect(host, "x/1")


def test_hidden_rows_do_not_fail(client: duckdb.DuckDBPyConnection) -> None:
    assert run_within(client, "SELECT id FROM d.main.v ORDER BY id") == [(1,), (2,)]
    assert run_within(client, "SELECT id FROM d.main.v WHERE name::INTEGER > 0 ORDER BY id") == [(1,), (2,)]
    assert run_within(client, "SELECT sum(name::INTEGER) FROM d.main.v") == [(3,)]


def test_an_error_tells_of_no_hidden_row(client: duckdb.DuckDBPyConnection, subtests: pytest.Subtests) -> None:
    for probe, sql in PROBES.items():
        with subtests.test(probe):
            hit, miss = (outcome(client, sql.format(v=v)) for v in ("TOPSECRET", "NOPE"))
            assert miss[0] == "ok", miss
            assert hit == miss


FAILING = {
    "grant": ("SELECT id, name, cat, 10 / (id - 3) AS y FROM main.items", "cat = 'x'"),
    "where": ("SELECT id, name, cat, 10 / (id - 3) AS y FROM main.items WHERE cat = 'x'", True),
}


@pytest.mark.parametrize("kind", FAILING)
def test_expression_of_the_view_does_not_run_on_a_hidden_row(
    provider: Provider, server: Server, host: str, kind: str
) -> None:
    sql, rows = FAILING[kind]
    made = provider.make(ROWS)
    made.view("main.v", grants={"select": rows})(lambda: sql)  # type: ignore[dict-item]
    server.add("d", made)
    client = connect(host, "x/1")
    for where in ("y <> 0", "y <> 0 AND name = 'TOPSECRET'", "y <> 0 AND id = 3"):
        expected = [(1,), (2,)] if where == "y <> 0" else []
        assert run_within(client, f"SELECT id FROM d.main.v WHERE {where} ORDER BY id") == expected


def test_column_postgres_cannot_give_whole(reset_postgres: None, server: Server, host: str) -> None:
    held = InPostgres()
    made = held.make(ROWS)
    with held.connect() as conn:
        conn.execute("ALTER TABLE main.items ALTER COLUMN price TYPE numeric")
        conn.execute("UPDATE main.items SET price = 1.00000000000000000000001 WHERE id = 3")
    made.view("main.v", grants={"select": "cat = 'x'"})(lambda: SQL)
    server.add("d", made)
    client = connect(host, "x/1")
    for name in ("TOPSECRET", "NOPE"):
        assert run_within(client, f"SELECT id FROM d.main.v WHERE price > 0 AND name = '{name}'") == []


def test_what_cannot_fail_still_reaches_postgres(
    reset_postgres: None, server: Server, host: str, statements: Callable[[], list[str]]
) -> None:
    made = InPostgres().make(ROWS)
    made.view("main.v", grants={"select": "cat = 'x'"})(lambda: SQL)
    made.view("main.all")(lambda: "SELECT id, price * 2 AS twice FROM main.items")
    server.add("d", made)
    client = connect(host, "x/1")
    for sql, fenced in [
        ("SELECT name FROM d.main.v WHERE id = 2", False),
        ("SELECT name FROM d.main.v WHERE id = 2 AND name::INTEGER > 0", True),
        ("SELECT twice FROM d.main.all WHERE id = 2", False),
    ]:
        before = len(statements())
        assert len(run_within(client, sql)) == 1
        [sent] = [s for s in statements()[before:] if '"main"."items"' in s]
        assert "= 2)" in sent and ("OFFSET 0" in sent) == fenced, sent
