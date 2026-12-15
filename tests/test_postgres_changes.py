"""UPDATE and DELETE on Postgres tables: one statement there, on the rows the client and its grants name."""

import copy
import json
from collections.abc import Callable

import duckdb
import psycopg
import pytest
import websockets
from n6k_protocol import pack_frame

from n6k_fusion import Server

from test_attach import run_within
from test_context import connect, host  # noqa: F401  (host is a fixture)
from test_federation import AWKWARD, statements  # noqa: F401  (statements is a fixture)
from test_postgres import PG, PG_DATABASE, pg_tables, postgres  # noqa: F401  (pg_tables is a fixture)
from test_postgres_filters import A, B, C, tasks  # noqa: F401  (tasks is a fixture)
from test_postgres_transactions import admin, settles  # noqa: F401  (admin is a fixture)
from test_postgres_types import TYPES, in_postgres, quoted, typed  # noqa: F401  (typed is a fixture)
from test_postgres_writes import Attach, attach, rows  # noqa: F401  (attach is a fixture)
from test_security import SCAN, read_rel, run_plan
from test_shared_transactions import PG_NS, Client
from test_wire import hello, recv
from test_write_catalog import write_plan

ALL = {"select": True, "insert": True, "update": True, "delete": True}


def test_update_one(attach: Attach, admin: psycopg.Connection, statements: Callable[[], list[str]]) -> None:
    client = attach(public__users=ALL)
    assert run_within(client, "UPDATE pg.public.users SET name = 'anna' WHERE id = 1") == [(1,)]
    assert rows(admin, "SELECT * FROM public.users ORDER BY id") == [(1, "anna", 1), (2, "bob", 2), (3, "cy", 1)]
    sent = [s for s in statements() if '"users"' in s]
    assert len(sent) == 1 and "UPDATE" in sent[0], sent
    assert settles(admin)


def test_delete_some(attach: Attach, admin: psycopg.Connection, statements: Callable[[], list[str]]) -> None:
    client = attach(public__users=ALL)
    assert run_within(client, "DELETE FROM pg.public.users WHERE tenant = 1") == [(2,)]
    assert rows(admin, "SELECT id FROM public.users") == [(2,)]
    sent = [s for s in statements() if '"users"' in s]
    assert len(sent) == 1 and "DELETE" in sent[0], sent


def test_every_row(attach: Attach, admin: psycopg.Connection) -> None:
    client = attach(public__users=ALL)
    assert run_within(client, "UPDATE pg.public.users SET tenant = 9") == [(3,)]
    assert rows(admin, "SELECT DISTINCT tenant FROM public.users") == [(9,)]
    assert run_within(client, "DELETE FROM pg.public.users") == [(3,)]
    assert run_within(client, "DELETE FROM pg.public.users") == [(0,)]


def test_new_values_from_old(attach: Attach, admin: psycopg.Connection) -> None:
    client = attach(public__orders=ALL)
    run_within(client, "UPDATE pg.public.orders SET total = total * 2 + 1, user_id = oid, oid = user_id WHERE oid = 10")
    assert rows(admin, "SELECT * FROM public.orders WHERE user_id = 10") == [(1, 10, 11.0)]


def test_without_a_primary_key(attach: Attach, admin: psycopg.Connection) -> None:
    admin.execute("CREATE TABLE public.twin (a integer, b text); INSERT INTO public.twin VALUES (1, 'x'), (1, 'x'), (2, NULL)")
    client = attach(public__twin=ALL)
    assert run_within(client, "UPDATE pg.public.twin SET b = 'y' WHERE a = 1") == [(2,)]
    assert run_within(client, "DELETE FROM pg.public.twin WHERE b IS NULL") == [(1,)]
    assert rows(admin, "SELECT * FROM public.twin") == [(1, "y"), (1, "y")]


def test_change_a_primary_key(attach: Attach, admin: psycopg.Connection) -> None:
    client = attach(public__users=ALL)
    assert run_within(client, "UPDATE pg.public.users SET id = 10 WHERE id = 1") == [(1,)]
    assert rows(admin, "SELECT name FROM public.users WHERE id = 10") == [("ann",)]


@pytest.mark.parametrize("name", [n for n in TYPES if "[]" not in TYPES[n][2]])
def test_set_every_type(typed: psycopg.Connection, attach: Attach, admin: psycopg.Connection, name: str) -> None:
    """Row 2, all nulls, takes row 1's value as the client reads it; row 1 becomes null."""
    client = attach(public__types=ALL)
    expected = rows(admin, f"SELECT {quoted(name)}::text FROM public.types WHERE n = 1")
    client.execute(f"CREATE TEMP TABLE copied AS SELECT {quoted(name)} AS v FROM pg.public.types WHERE n = 1")
    literal = run_within(client, "SELECT v::VARCHAR FROM copied")[0][0]
    sql_type = TYPES[name][2]
    client.execute("SET VARIABLE v = ?", [literal])
    run_within(client, f"UPDATE pg.public.types SET {quoted(name)} = getvariable('v')::{sql_type} WHERE n = 2")
    run_within(client, f"UPDATE pg.public.types SET {quoted(name)} = NULL WHERE n = 1")
    assert rows(admin, f"SELECT {quoted(name)}::text FROM public.types ORDER BY n") == [(None,), expected[0]]


CONDITIONS = [
    "priority > 'low'",
    "priority <> 'high'",
    "email = 'ann@x'",
    "email = 'Ann@x'",
    f"id = '{B}'",
    f"id = '{B.upper()}'",
    f"id IN ('{A}', '{C}')",
    f"id > '{A}'",
    "id LIKE 'bbbb%'",
    "due > TIMESTAMPTZ '2024-01-01 00:00:00+00'",
    "seen < TIMESTAMP '1970-01-01'",
    "day = DATE '1960-01-01'",
    "hour > TIME '01:00'",
    "cost > 1.1",
    "cost = 2.20 OR day IS NULL",
    "NOT (priority = 'high')",
]


@pytest.mark.parametrize("where", CONDITIONS)
def test_changes_the_rows_a_select_returns(
    tasks: psycopg.Connection, server: Server, server_url: str, client: duckdb.DuckDBPyConnection, where: str
) -> None:
    server.add("all", postgres(public__tasks=ALL))
    client.execute(f"ATTACH 'n6k://{server_url}' AS \"all\" (TYPE n6k)")
    table = '"all".public.tasks'
    selected = run_within(client, f"SELECT n FROM {table} WHERE {where} ORDER BY n")
    assert run_within(client, f"UPDATE {table} SET n = n WHERE {where}") == [(len(selected),)]
    run_within(client, f"UPDATE {table} SET day = DATE '2000-02-02' WHERE {where}")
    assert tasks.execute("SELECT n FROM public.tasks WHERE day = '2000-02-02' ORDER BY n").fetchall() == selected
    kept = tasks.execute("SELECT n FROM public.tasks WHERE day IS DISTINCT FROM '2000-02-02' ORDER BY n").fetchall()
    if "day" not in where:
        run_within(client, f"DELETE FROM {table} WHERE {where}")
        assert tasks.execute("SELECT n FROM public.tasks ORDER BY n").fetchall() == kept


def test_awkward_strings(attach: Attach, admin: psycopg.Connection) -> None:
    client = attach(public__users={**ALL, "delete": "tenant = 1", "update": "tenant = 1"})
    for i, value in enumerate(AWKWARD):
        admin.execute("INSERT INTO public.users VALUES (%s, %s, 1)", [100 + i, value])
    for i, value in enumerate(AWKWARD):
        literal = "'" + value.replace("'", "''") + "'"
        assert run_within(client, f"UPDATE pg.public.users SET name = '!' WHERE name = {literal}") == [(1,)]
        assert run_within(client, f"UPDATE pg.public.users SET name = {literal} WHERE name = '!'") == [(1,)]
        assert rows(admin, f"SELECT name FROM public.users WHERE id = {100 + i}") == [(value,)]
        assert run_within(client, f"DELETE FROM pg.public.users WHERE name = {literal}") == [(1,)]
    assert rows(admin, "SELECT name FROM public.users ORDER BY id") == [("ann",), ("bob",), ("cy",)]


def test_rollback(attach: Attach, admin: psycopg.Connection) -> None:
    client = attach(public__users=ALL)
    client.execute("BEGIN")
    run_within(client, "UPDATE pg.public.users SET name = 'x'")
    run_within(client, "DELETE FROM pg.public.users WHERE id = 1")
    assert run_within(client, "SELECT * FROM pg.public.users ORDER BY id") == [(2, "x", 2), (3, "x", 1)]
    run_within(client, "ROLLBACK")
    assert rows(admin, "SELECT name FROM public.users ORDER BY id") == [("ann",), ("bob",), ("cy",)]


def test_conflict_is_an_error(attach: Attach, admin: psycopg.Connection) -> None:
    client = attach(public__users=ALL)
    client.execute("BEGIN")
    run_within(client, "SELECT * FROM pg.public.users")
    admin.execute("UPDATE public.users SET name = 'first' WHERE id = 1")
    with pytest.raises(duckdb.TransactionException, match="could not serialize"):
        run_within(client, "UPDATE pg.public.users SET name = 'second' WHERE id = 1")
    assert settles(admin)
    assert rows(admin, "SELECT name FROM public.users WHERE id = 1") == [("first",)]


def test_grant_filters_limit_the_rows(attach: Attach, admin: psycopg.Connection) -> None:
    client = attach(public__users={"select": "id < 3", "update": "tenant = 1", "delete": "tenant = 2"})
    assert run_within(client, "UPDATE pg.public.users SET name = 'x'") == [(1,)]
    assert rows(admin, "SELECT id FROM public.users WHERE name = 'x'") == [(1,)]
    assert run_within(client, "DELETE FROM pg.public.users") == [(1,)]
    assert rows(admin, "SELECT id FROM public.users ORDER BY id") == [(1,), (3,)]


@pytest.mark.parametrize("new", ["tenant = 2", "tenant = NULL", "name = 'steal'"])
def test_update_policy_checks_the_new_row(attach: Attach, admin: psycopg.Connection, new: str) -> None:
    admin.execute("INSERT INTO public.log (note, tenant) VALUES ('a', 1), ('b', 1)")
    client = attach(public__log={"select": True, "update": "tenant = 1"})
    with pytest.raises(duckdb.Error, match="update policy"):
        run_within(client, f"UPDATE pg.public.log SET {new.replace('name', 'note')}")
    assert rows(admin, "SELECT note, tenant FROM public.log ORDER BY id") == [("a", 1), ("b", 1)]


def test_filters_read_the_context(pg_tables: None, admin: psycopg.Connection, server: Server, host: str) -> None:
    grant = "tenant = $tenant"
    server.add("d", postgres(public__users={"select": True, "update": grant, "delete": grant, "insert": grant}))
    client = connect(host, "ann/2")
    assert run_within(client, "UPDATE d.public.users SET name = 'mine'") == [(1,)]
    with pytest.raises(duckdb.Error, match="insert policy"):
        run_within(client, "INSERT INTO d.public.users VALUES (5, 'e', 1)")
    run_within(client, "INSERT INTO d.public.users VALUES (5, 'e', 2)")
    assert run_within(client, "DELETE FROM d.public.users") == [(2,)]
    assert rows(admin, "SELECT name FROM public.users ORDER BY id") == [("ann",), ("cy",)]


async def change(server_url: str, plan: str) -> str | None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await ws.send(pack_frame({"t": 15, "ns": PG_NS, "catalog": "pg", "capabilities": []}))
        assert (await recv(ws))[0]["t"] == 16
        client = Client(ws)
        link = await client.link(PG_NS, None)
        await client.control(link, f"PLAN\n1\n1\n0\n{plan}")
        return (await client.reply(link))[1]


def on_items(name: str, table: str = "items") -> dict[str, object]:
    plan: dict[str, object] = json.loads(write_plan(name, ""))
    detail_of(plan).update(schema="public", table=table)
    return plan


def detail_of(plan: dict[str, object]) -> dict[str, object]:
    [write] = plan["relations"][0]["root"]["input"]["extensionSingle"]["input"].values()  # type: ignore[index]
    return write["detail"]  # type: ignore[no-any-return]


@pytest.fixture
def items(admin: psycopg.Connection) -> psycopg.Connection:
    """What the captured plans are over: they change the row of id 2."""
    admin.execute("""
        DROP TABLE IF EXISTS public.items;
        CREATE TABLE public.items (id bigint, name text, price double precision, cat text);
        INSERT INTO public.items VALUES (1, 'a', 1, 'x'), (2, 'b', 2, 'x'), (3, 'c', 10, 'y');
    """)
    return admin


CONTENTS = "SELECT id, price FROM public.items ORDER BY id"


async def test_change_that_ends_its_transaction_commits(items: psycopg.Connection, server: Server, server_url: str) -> None:
    server.add("pg", postgres(public__items=ALL))
    assert await change(server_url, json.dumps(on_items("update"))) is None
    assert rows(items, CONTENTS) == [(1, 1.0), (2, 3.0), (3, 10.0)]


@pytest.mark.parametrize("verb", ["update", "delete"])
@pytest.mark.parametrize("grants", [{"select": True}, {"update": True, "delete": True}, {"select": True, "insert": True}])
async def test_ungranted_change_is_refused_by_the_server(
    items: psycopg.Connection, server: Server, server_url: str, verb: str, grants: dict[str, object]
) -> None:
    """A change reads the rows it names, so it needs `select` too."""
    server.add("pg", postgres(public__items=grants))
    error = await change(server_url, json.dumps(on_items(verb)))
    assert error and "does not take" in error
    assert rows(items, CONTENTS) == [(1, 1.0), (2, 2.0), (3, 10.0)]


async def test_condition_cannot_read_another_table(items: psycopg.Connection, server: Server, server_url: str) -> None:
    server.add("pg", postgres(public__items=ALL))
    plan = on_items("delete")
    read = {
        "read": {
            "baseSchema": {"names": ["id"], "struct": {"types": [{"i64": {}}], "nullability": "NULLABILITY_REQUIRED"}},
            "namedTable": {"names": ["pg", "public", "secret"]},
        }
    }
    detail_of(plan)["condition"] = {"subquery": {"setPredicate": {"predicateOp": "PREDICATE_OP_EXISTS", "tuples": read}}}
    assert await change(server_url, json.dumps(plan))
    detail_of(plan)["condition"]["subquery"]["setPredicate"]["tuples"]["read"]["namedTable"]["names"][2] = "items"  # type: ignore[index]
    assert await change(server_url, json.dumps(plan))
    assert rows(items, "SELECT count(*) FROM public.items") == [(3,)]


NULLABLE = {"nullability": "NULLABILITY_NULLABLE"}
# CAST(name AS BIGINT) = 5
FAILS_ON_TEXT = {
    "scalarFunction": {
        "functionReference": 1,
        "outputType": {"bool": NULLABLE},
        "arguments": [
            {
                "value": {
                    "cast": {
                        "type": {"i64": NULLABLE},
                        "input": {
                            "selection": {"directReference": {"structField": {"field": 1}}, "rootReference": {}}
                        },
                        "failureBehavior": "FAILURE_BEHAVIOR_THROW_EXCEPTION",
                    }
                }
            },
            {"value": {"literal": {"i64": "5"}}},
        ],
    }
}


# Postgres runs what it reckons cheapest first: the last costs more than the client's cast.
@pytest.mark.parametrize("visible", ["cat = 'y'", "lower(upper(lower(cat))) = 'y'"])
@pytest.mark.parametrize("how", ["read", "update", "delete"])
async def test_errors_do_not_tell_of_hidden_rows(
    items: psycopg.Connection, server: Server, server_url: str, how: str, visible: str
) -> None:
    items.execute("UPDATE public.items SET name = CASE WHEN cat = 'y' THEN '5' ELSE 'HIDDEN' END")
    server.add("pg", postgres(public__items={"select": visible, "update": True, "delete": True}))
    if how == "read":
        functions = on_items("update")
        plan = copy.deepcopy(SCAN)
        plan.update({k: functions[k] for k in ("extensions", "extensionUris")})
        read = read_rel(plan)
        read["namedTable"]["names"] = ["pg", "public", "items"]
        del read["projection"]
        root = plan["relations"][0]["root"]
        root["input"]["extensionSingle"]["input"] = {"filter": {"input": {"read": read}, "condition": FAILS_ON_TEXT}}
        root["names"] = ["c0", "c1", "c2", "c3"]
        end, _ = await run_plan(server_url, plan, catalog="pg")
        error = end.get("exception_message")
    else:
        change_plan = on_items(how)
        detail_of(change_plan)["condition"] = FAILS_ON_TEXT
        error = await change(server_url, json.dumps(change_plan))
        changed = {"update": [(3, 11.0)], "delete": []}[how]
        assert rows(items, "SELECT id, price FROM public.items WHERE id = 3") == changed
    assert error is None


def test_index_is_used_beside_a_grant_filter(
    tasks: psycopg.Connection,
    server: Server,
    server_url: str,
    client: duckdb.DuckDBPyConnection,
    statements: Callable[[], list[str]],
) -> None:
    tasks.execute("INSERT INTO public.tasks (n, id) SELECT g, gen_random_uuid() FROM generate_series(100, 20000) g")
    tasks.execute("ANALYZE public.tasks")
    server.add("all", postgres(public__tasks={"select": "n < 30000", "update": "n > 0"}))
    client.execute(f"ATTACH 'n6k://{server_url}' AS \"all\" (TYPE n6k)")
    assert run_within(client, f"SELECT n FROM \"all\".public.tasks WHERE id = '{A}'") == [(1,)]
    assert run_within(client, f"UPDATE \"all\".public.tasks SET day = NULL WHERE id = '{A}'") == [(1,)]
    sent = [s.split(": ", 2)[2].removeprefix("DECLARE n6k_0 NO SCROLL CURSOR FOR ") for s in statements() if '"tasks"' in s]
    assert len(sent) == 2, sent
    for query in sent:
        plan = "\n".join(row[0] for row in tasks.execute(f"EXPLAIN {query}".encode()).fetchall())
        assert "tasks_pkey" in plan, f"{query}\n{plan}"
