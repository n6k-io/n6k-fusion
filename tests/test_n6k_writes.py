"""Writes to what a remote n6k server serves. Against this server, and DuckDB's."""

from collections.abc import Callable
from typing import Any

import duckdb
import pytest
from helpers import EVERYTHING, connect, run_within
from n6k_fusion import Event, N6kRemote, Server
from n6k_fusion.grants import Grants
from n6k_remotes import (
    ALL_ROWS,
    NO_CONSTANTS,
    TYPES,
    Kept,
    OfDuckDB,
    as_served,
    assert_eventually_equals,
    nan_comparable,
)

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
    server: Server, host: str, remote_hosts: Callable[[Server], str], condition: str, sent: bool
) -> None:
    """The remote may try it on a row before it hides it."""
    events: list[Event] = []
    remote = Server(on_event=events.append)
    remote.add("src", Kept().functions)
    grants: dict[str, dict[str, Any]] = {"main.items": ALL_ROWS, "main.orders": {"select": "oid < 12"}}
    server.add("d", N6kRemote(remote_hosts(remote)).provider("src", grants=grants))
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
def watched(remote_hosts: Callable[[Server], str], server: Server) -> Callable[..., tuple[Kept, list[Event]]]:
    """A remote of Python tables, under grants of its own, served as `d` under others."""

    def watched(theirs: dict[str, Any], ours: dict[str, Any]) -> tuple[Kept, list[Event]]:
        kept = Kept()
        events: list[Event] = []
        remote = Server(on_event=events.append)
        kept.functions.set_grants({"main.items": theirs})
        remote.add("src", kept.functions)
        server.add("d", N6kRemote(remote_hosts(remote)).provider("src", grants={"main.items": ours}))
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
