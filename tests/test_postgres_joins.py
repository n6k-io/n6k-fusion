"""Joins of Postgres tables, in every shape a client sends: DuckDB's answer, from one statement."""

from collections.abc import Callable

import duckdb
import psycopg
import pytest

from n6k_fusion import Server

from test_attach import run_within
from test_federation import statements  # noqa: F401  (a fixture)
from test_postgres import pg_tables, postgres  # noqa: F401  (pg_tables is a fixture)
from test_postgres_filters import A, tasks  # noqa: F401  (tasks is a fixture)

TABLES = {"users": "public.users", "orders": "public.orders", "tasks": "public.tasks", "notes": "public.notes"}

SHAPES = {
    "reordered": "SELECT u.id, o.oid FROM {users} u JOIN {orders} o ON o.user_id = u.tenant",
    "other_side_first": "SELECT o.oid, u.name FROM {users} u JOIN {orders} o ON o.total = u.id",
    "sorted_by_unselected": "SELECT u.name, o.total FROM {users} u JOIN {orders} o ON o.user_id = u.id ORDER BY o.oid",
    "self": "SELECT a.name, b.name FROM {users} a JOIN {users} b ON a.id = b.tenant ORDER BY 1, 2",
    "three": "SELECT a.name, b.name, o.oid FROM {users} a JOIN {users} b ON a.tenant = b.tenant JOIN {orders} o ON o.user_id = b.id",
    "left": "SELECT u.name, o.total FROM {users} u LEFT JOIN {orders} o ON o.user_id = u.id AND o.total > 3",
    "full": "SELECT u.name, o.total FROM {users} u FULL JOIN {orders} o ON o.user_id = u.tenant",
    "inequality": "SELECT u.name, o.oid FROM {users} u JOIN {orders} o ON o.user_id = u.id AND o.total > u.tenant",
    "cross": "SELECT u.name, o.oid FROM {users} u, {orders} o WHERE o.total > 50",
    "grouped": "SELECT u.name, count(*), max(o.total) FROM {users} u JOIN {orders} o ON o.user_id = u.id GROUP BY u.name",
    "having": "SELECT u.name FROM {users} u JOIN {orders} o ON o.user_id = u.id GROUP BY u.name HAVING count(*) > 1",
    "distinct": "SELECT DISTINCT u.tenant FROM {users} u JOIN {orders} o ON o.user_id = u.id",
    "limited_side": "SELECT u.name FROM (SELECT * FROM {users} ORDER BY id LIMIT 2) u JOIN {orders} o ON o.user_id = u.id",
    "limited": "SELECT u.name, o.oid FROM {users} u JOIN {orders} o ON o.user_id = u.id ORDER BY o.oid DESC LIMIT 2",
    "in": "SELECT name FROM {users} WHERE id IN (SELECT user_id FROM {orders} WHERE total > 3)",
    "not_in": "SELECT name FROM {users} WHERE id NOT IN (SELECT user_id FROM {orders} WHERE total > 50)",
    "not_in_nulls": "SELECT n FROM {tasks} WHERE id NOT IN (SELECT task FROM {notes})",
    "not_in_null_key": "SELECT n FROM {notes} WHERE task NOT IN (SELECT id FROM {tasks} WHERE n = 1)",
    "in_selected": "SELECT n, task IN (SELECT id FROM {tasks} WHERE n < 3) FROM {notes}",
    "not_in_correlated": "SELECT n FROM {notes} o WHERE task NOT IN (SELECT id FROM {tasks} t WHERE t.priority = o.priority)",
    "in_or": "SELECT name FROM {users} WHERE id = 2 OR id IN (SELECT user_id FROM {orders} WHERE total < 3)",
    "rollup": "SELECT u.name, o.user_id, count(*) FROM {users} u JOIN {orders} o ON o.user_id = u.id GROUP BY ROLLUP (u.name, o.user_id)",
    "window": "SELECT u.name, row_number() OVER (PARTITION BY u.id ORDER BY o.oid) FROM {users} u JOIN {orders} o ON o.user_id = u.id",
    "constant": "SELECT 'it''s \\', u.id, o.oid FROM {users} u JOIN {orders} o ON o.user_id = u.id",
    "not_exists": "SELECT name FROM {users} u WHERE NOT EXISTS (SELECT 1 FROM {orders} o WHERE o.user_id = u.id AND o.total < 50)",
    "exists": "SELECT name FROM {users} u WHERE EXISTS (SELECT 1 FROM {orders} o WHERE o.user_id = u.id AND o.total > 3)",
    "semi": "SELECT u.name FROM {users} u SEMI JOIN {orders} o ON o.user_id = u.id AND o.total > 3",
    "anti": "SELECT u.name FROM {users} u ANTI JOIN {orders} o ON o.total = u.id",
    "anti_some": "SELECT t.n FROM {tasks} t ANTI JOIN {notes} n ON n.task = t.id",
    "scalar": "SELECT name FROM {users} WHERE id = (SELECT max(user_id) FROM {orders})",
    "union": "SELECT u.name FROM {users} u JOIN {orders} o ON o.user_id = u.id UNION ALL SELECT name FROM {users}",
    "uuid_to_uuid": "SELECT t.n, n.n FROM {notes} n JOIN {tasks} t ON n.task = t.id",
    "uuid_to_text": "SELECT t.n, n.n FROM {notes} n JOIN {tasks} t ON t.id = n.email",
    "uuid_selected": "SELECT n.task, t.id, t.priority FROM {notes} n LEFT JOIN {tasks} t ON n.task = t.id",
    "uuid_filtered": f"SELECT t.n, n.n FROM {{notes}} n JOIN {{tasks}} t ON n.task = t.id WHERE t.id = '{A}'",
    "uuid_grouped": "SELECT t.id, count(*), min(t.id) FROM {notes} n JOIN {tasks} t ON n.task = t.id GROUP BY t.id",
    "uuid_in": "SELECT n FROM {tasks} WHERE id IN (SELECT task FROM {notes})",
    "uuid_union": "SELECT id FROM {tasks} UNION ALL SELECT email FROM {notes}",
    "uuid_sorted": "SELECT t.id FROM {notes} n JOIN {tasks} t ON n.task = t.id ORDER BY t.id DESC",
    "enums": "SELECT t.n, n.n FROM {notes} n JOIN {tasks} t ON n.priority = t.priority AND t.priority > 'b'",
}


@pytest.fixture
def copies(
    tasks: psycopg.Connection, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> duckdb.DuckDBPyConnection:
    """``all``: every table; ``memory.<name>``: a copy DuckDB holds."""
    server.add("all", postgres(**{t.replace(".", "__"): {"select": True} for t in TABLES.values()}))
    client.execute(f"ATTACH 'n6k://{server_url}' AS \"all\" (TYPE n6k)")
    for name, table in TABLES.items():
        client.execute(f'CREATE TABLE memory.{name} AS SELECT * FROM "all".{table}')
    return client


@pytest.mark.parametrize("shape", SHAPES)
def test_join_shape(copies: duckdb.DuckDBPyConnection, statements: Callable[[], list[str]], shape: str) -> None:
    sql = SHAPES[shape]
    expected = run_within(copies, sql.format(**{name: f"memory.{name}" for name in TABLES}))

    def queries() -> list[str]:
        return [s for s in statements() if '"public"' in s]

    before = len(queries())
    got = run_within(copies, sql.format(**{name: f'"all".{table}' for name, table in TABLES.items()}))
    if "ORDER BY" in sql.rpartition(")")[2]:
        assert got == expected
    else:
        assert sorted(got, key=str) == sorted(expected, key=str)
    assert len(queries()) - before == 1, queries()[before:]
