"""Every statement that writes one table and reads another, whichever databases hold them.

`stock` is written and `deliveries` read. Before each statement:

    stock (id, name, qty, price)      deliveries (id, name, qty, price)
      1  ann   5   1.0                  1  ann   3   9.0
      2  bob   8   2.0                  2  bob   0   0.0
      3  cy    2   3.0                  4  dee   7   4.0
"""

from collections.abc import Callable, Iterator
from typing import Any

import duckdb
import psycopg
import pyarrow as pa
import pytest
from conftest import Web
from helpers import PG, PG_DATABASE, run_within
from n6k_fusion import Postgres, PythonDatabase, Rows, Server
from n6k_fusion.grants import Grants

Row = tuple[int, str | None, int | None, float | None]
STOCK: list[Row] = [(1, "ann", 5, 1.0), (2, "bob", 8, 2.0), (3, "cy", 2, 3.0)]
DELIVERIES: list[Row] = [(1, "ann", 3, 9.0), (2, "bob", 0, 0.0), (4, "dee", 7, 4.0)]
SCHEMA = pa.schema([("id", pa.int64()), ("name", pa.string()), ("qty", pa.int64()), ("price", pa.float64())])
ALL: dict[str, bool | str] = dict.fromkeys(["select", "insert", "update", "delete"], True)


def table_of(rows: list[Row]) -> pa.Table:
    return pa.Table.from_pylist([dict(zip(SCHEMA.names, row, strict=True)) for row in rows], schema=SCHEMA)


class Python:
    """`stock` and `deliveries` as a host would hold them, and the hooks called for `stock`."""

    def __init__(self, grants: dict[str, bool | str], merges: bool = True) -> None:
        self.rows = {row[0]: row for row in STOCK}
        self.calls: list[str] = []
        self.grants: Grants = {"main.stock": grants, "main.deliveries": {"select": True}}
        self.database = PythonDatabase()
        hooks: dict[str, Any] = {"on_merge": self.merge} if merges else {}
        self.database.table(
            "main.stock",
            lambda: table_of(list(self.rows.values())),
            returns=SCHEMA,
            primary_keys=["id"],
            on_insert=self.insert,
            on_update=self.update,
            on_delete=self.delete,
            **hooks,
        )
        self.database.table("main.deliveries", lambda: table_of(DELIVERIES), returns=SCHEMA)

    def _insert(self, rows: Rows) -> None:
        for row in rows.to_pylist():
            assert row["id"] not in self.rows, "inserted twice"
            self.rows[row["id"]] = tuple(row.values())

    def _update(self, rows: Rows, columns: list[str]) -> None:
        for row in rows.to_pylist():
            held = dict(zip(SCHEMA.names, self.rows[row["id"]], strict=True))
            held.update({c: row[c] for c in columns})
            self.rows[row["id"]] = tuple(held.values())  # type: ignore[assignment]

    def _delete(self, keys: Rows) -> None:
        for key in keys.to_pylist():
            del self.rows[key["id"]]

    def insert(self, rows: Rows) -> None:
        self.calls.append("insert")
        self._insert(rows)

    def update(self, rows: Rows, columns: list[str]) -> None:
        self.calls.append("update")
        self._update(rows, columns)

    def delete(self, keys: Rows) -> None:
        self.calls.append("delete")
        self._delete(keys)

    def merge(self, inserts: Rows, updates: Rows, columns: list[str], deletes: Rows) -> None:
        self.calls.append("merge")
        self._insert(inserts)
        self._update(updates, columns)
        self._delete(deletes)

    def stored(self) -> list[Row]:
        return sorted(self.rows.values())


class InPostgres:
    def __init__(self, grants: dict[str, bool | str]) -> None:
        columns = "(id bigint PRIMARY KEY, name text, qty bigint, price double precision)"
        with self.connect() as conn:
            conn.execute(f"""
                SET client_min_messages = warning;
                SET lock_timeout = '5s';
                DROP TABLE IF EXISTS public.stock, public.deliveries;
                CREATE TABLE public.stock {columns};
                CREATE TABLE public.deliveries {columns};
            """)
            with conn.cursor() as cursor:
                cursor.executemany("INSERT INTO public.stock VALUES (%s, %s, %s, %s)", STOCK)
                cursor.executemany("INSERT INTO public.deliveries VALUES (%s, %s, %s, %s)", DELIVERIES)
        self.grants: Grants = {"public.stock": grants, "public.deliveries": {"select": True}}
        self.database = Postgres(**PG, sslmode="disable", tables=list(self.grants), grants=self.grants)

    def connect(self) -> psycopg.Connection:
        return psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"], autocommit=True)

    def stored(self) -> list[Row]:
        with self.connect() as conn:
            return conn.execute("SELECT * FROM public.stock ORDER BY id").fetchall()


class Served:
    """`stock` in one kind of database, `deliveries` in another or the same."""

    def __init__(
        self, server: Server, client: duckdb.DuckDBPyConnection, url: str, stock: str, deliveries: str
    ) -> None:
        self.server, self.client, self.url, self.kinds = server, client, url, (stock, deliveries)

    def start(self, **grants: bool | str) -> Served:
        made = {kind: {"PY": Python, "PG": InPostgres}[kind](grants or ALL) for kind in sorted(set(self.kinds))}
        for kind, held in made.items():
            held.database.set_grants(held.grants)
            self.server.add(kind, held.database)
            self.client.execute(f"ATTACH 'n6k://{self.url}' AS {kind} (TYPE n6k)")
        self.held = made[self.kinds[0]]
        schema = {"PY": "main", "PG": "public"}
        self.names = {
            "stock": f"{self.kinds[0]}.{schema[self.kinds[0]]}.stock",
            "deliveries": f"{self.kinds[1]}.{schema[self.kinds[1]]}.deliveries",
        }
        return self

    def run(self, sql: str) -> list[tuple[Any, ...]]:
        return run_within(self.client, sql.format(**self.names))

    def stored(self) -> list[Row]:
        stored: list[Row] = self.held.stored()
        return stored


@pytest.fixture(
    params=["PY PY", "PG PG", "PY PG", "PG PY"], ids=lambda p: "stock in {}, deliveries in {}".format(*p.split())
)
def served(
    request: pytest.FixtureRequest, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> Iterator[Served]:
    if "PG" in request.param:
        request.getfixturevalue("reset_postgres")
    yield Served(server, client, server_url, *request.param.split())


MERGE = """
    MERGE INTO {stock} t USING {deliveries} s ON t.id = s.id
    WHEN MATCHED AND s.price = 0 THEN DELETE
    WHEN MATCHED THEN UPDATE SET price = t.price + s.price
    WHEN NOT MATCHED THEN INSERT (id, name, qty, price) VALUES (s.id, s.name, s.qty, s.price)
"""


def test_insert_select(served: Served) -> None:
    assert served.start().run("INSERT INTO {stock} SELECT * FROM {deliveries} WHERE id = 4") == [(1,)]
    assert served.stored() == [(1, "ann", 5, 1.0), (2, "bob", 8, 2.0), (3, "cy", 2, 3.0), (4, "dee", 7, 4.0)]


def test_insert_from_itself(served: Served) -> None:
    served.start().run("INSERT INTO {stock} SELECT id + 10, name, qty, price FROM {stock} WHERE id < 3")
    assert served.stored() == [
        (1, "ann", 5, 1.0),
        (2, "bob", 8, 2.0),
        (3, "cy", 2, 3.0),
        (11, "ann", 5, 1.0),
        (12, "bob", 8, 2.0),
    ]


def test_update_from(served: Served) -> None:
    sql = "UPDATE {stock} t SET price = t.price + s.price FROM {deliveries} s WHERE t.id = s.id"
    assert served.start().run(sql) == [(2,)]
    assert served.stored() == [(1, "ann", 5, 10.0), (2, "bob", 8, 2.0), (3, "cy", 2, 3.0)]


def test_update_from_rows_of_the_client(served: Served) -> None:
    sql = "UPDATE {stock} t SET price = s.p FROM (VALUES (1, 7.5::DOUBLE), (9, 0::DOUBLE)) s(i, p) WHERE t.id = s.i"
    assert served.start().run(sql) == [(1,)]
    assert served.stored() == [(1, "ann", 5, 7.5), (2, "bob", 8, 2.0), (3, "cy", 2, 3.0)]


def test_delete_using(served: Served) -> None:
    sql = "DELETE FROM {stock} t USING {deliveries} s WHERE t.id = s.id AND s.price > 1"
    assert served.start().run(sql) == [(1,)]
    assert served.stored() == [(2, "bob", 8, 2.0), (3, "cy", 2, 3.0)]


def test_merge(served: Served) -> None:
    assert served.start().run(MERGE) == [(3,)]
    assert served.stored() == [(1, "ann", 5, 10.0), (3, "cy", 2, 3.0), (4, "dee", 7, 4.0)]
    if isinstance(served.held, Python):
        assert served.held.calls == ["merge"]


def test_conflict_do_nothing(served: Served) -> None:
    assert served.start().run("INSERT INTO {stock} SELECT * FROM {deliveries} ON CONFLICT DO NOTHING") == [(1,)]
    assert served.stored() == [(1, "ann", 5, 1.0), (2, "bob", 8, 2.0), (3, "cy", 2, 3.0), (4, "dee", 7, 4.0)]
    if isinstance(served.held, Python):
        assert served.held.calls == ["insert"]


def test_conflict_do_update(served: Served) -> None:
    sql = "INSERT INTO {stock} SELECT * FROM {deliveries} ON CONFLICT (id) DO UPDATE SET price = excluded.price"
    assert served.start().run(sql) == [(3,)]
    assert served.stored() == [(1, "ann", 5, 9.0), (2, "bob", 8, 0.0), (3, "cy", 2, 3.0), (4, "dee", 7, 4.0)]


def test_merge_of_integers(served: Served) -> None:
    sql = """
        MERGE INTO {stock} t USING {deliveries} s ON t.id = s.id
        WHEN MATCHED AND s.qty = 0 THEN DELETE
        WHEN MATCHED THEN UPDATE SET qty = t.qty + s.qty
        WHEN NOT MATCHED THEN INSERT (id, name, qty, price) VALUES (s.id, s.name, s.qty, s.price)
    """
    assert served.start().run(sql) == [(3,)]
    assert served.stored() == [(1, "ann", 8, 1.0), (3, "cy", 2, 3.0), (4, "dee", 7, 4.0)]


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE {stock} SET qty = qty + 9223372036854775807",
        "UPDATE {stock} t SET qty = t.qty * 9223372036854775807 FROM {deliveries} s WHERE t.id = s.id",
        "SELECT qty - -9223372036854775807 FROM {stock}",
        "SELECT t.qty FROM {stock} t JOIN {deliveries} s ON t.id = s.id AND t.qty + 9223372036854775807 > s.qty",
    ],
    ids=["update", "update from", "select", "join"],
)
def test_integers_do_not_wrap(served: Served, sql: str) -> None:
    with pytest.raises(duckdb.Error, match="(?i)overflow|out of range"):
        served.start().run(sql)
    assert served.stored() == STOCK


# What the client works out itself: the server has no `md5`, and `md5('ann') = '7e0d7f8a5d96c24ffcc840f31bce72b2'`.

ANN = "7e0d7f8a5d96c24ffcc840f31bce72b2"


def test_update_to_a_value_of_the_clients(served: Served) -> None:
    assert served.start().run("UPDATE {stock} SET name = md5(name) WHERE id = 1") == [(1,)]
    assert served.stored() == [(1, ANN, 5, 1.0), (2, "bob", 8, 2.0), (3, "cy", 2, 3.0)]


def test_update_where_the_client_says(served: Served) -> None:
    assert served.start().run(f"UPDATE {{stock}} SET price = 0 WHERE md5(name) = '{ANN}'") == [(1,)]
    assert served.stored() == [(1, "ann", 5, 0.0), (2, "bob", 8, 2.0), (3, "cy", 2, 3.0)]


def test_delete_where_the_client_says(served: Served) -> None:
    assert served.start().run(f"DELETE FROM {{stock}} WHERE md5(name) = '{ANN}'") == [(1,)]
    assert served.stored() == [(2, "bob", 8, 2.0), (3, "cy", 2, 3.0)]


def test_delete_where_the_client_says_returning(served: Served) -> None:
    assert served.start().run(f"DELETE FROM {{stock}} WHERE md5(name) = '{ANN}' RETURNING id") == [(1,)]


def test_merge_of_values_of_the_clients(served: Served) -> None:
    """The client sends it as a write for each clause, in one statement."""
    served.start().run("""
        MERGE INTO {stock} t USING {deliveries} s ON t.id = s.id
        WHEN MATCHED AND s.qty = 0 THEN DELETE
        WHEN MATCHED THEN UPDATE SET name = md5(s.name)
        WHEN NOT MATCHED THEN INSERT (id, name, qty, price) VALUES (s.id, s.name, s.qty, s.price)
    """)
    assert served.stored() == [(1, ANN, 5, 1.0), (3, "cy", 2, 3.0), (4, "dee", 7, 4.0)]
    if isinstance(served.held, Python):
        assert served.held.calls == ["merge"]


def test_where_in_subquery(served: Served) -> None:
    assert served.start().run("UPDATE {stock} SET price = 0 WHERE id IN (SELECT id FROM {deliveries})") == [(2,)]
    assert served.run("DELETE FROM {stock} WHERE id NOT IN (SELECT id FROM {deliveries})") == [(1,)]
    assert served.stored() == [(1, "ann", 5, 0.0), (2, "bob", 8, 0.0)]


def test_merge_not_matched_by_source(served: Served) -> None:
    served.start().run("""
        MERGE INTO {stock} t USING {deliveries} s ON t.id = s.id
        WHEN NOT MATCHED BY SOURCE THEN DELETE
    """)
    assert served.stored() == [(1, "ann", 5, 1.0), (2, "bob", 8, 2.0)]


# The rest of SQL


def test_cte_read_twice(served: Served) -> None:
    sql = """
        WITH c AS MATERIALIZED (SELECT id, price FROM {stock} WHERE id < 3)
        SELECT x.id, y.price + s.price FROM c x JOIN c y ON x.id = y.id JOIN {deliveries} s ON s.id = x.id ORDER BY 1
    """
    assert served.start().run(sql) == [(1, 10.0), (2, 2.0)]


def test_insert_some_columns_fills_nulls(served: Served) -> None:
    served.start().run("INSERT INTO {stock} (id) VALUES (9)")
    assert served.stored() == [*STOCK, (9, None, None, None)]


def test_merge_meeting_a_row_twice_is_an_error(served: Served) -> None:
    sql = """
        MERGE INTO {stock} t USING (SELECT 1::BIGINT AS i, price FROM {deliveries}) s ON t.id = s.i
        WHEN MATCHED THEN UPDATE SET price = s.price
    """
    with pytest.raises(duckdb.Error, match="twice"):
        served.start().run(sql)
    assert served.stored() == STOCK


@pytest.mark.parametrize("served", ["PG PG"], indirect=True, ids=["in one Postgres"])
def test_one_database_is_given_the_whole_statement(served: Served, statements: Callable[[], list[str]]) -> None:
    served.start().run(MERGE)
    reading = [s for s in statements() if '"public"."deliveries"' in s]
    assert len(reading) == 1 and 'UPDATE "public"."stock"' in reading[0], reading


# RETURNING


@pytest.mark.parametrize(
    ("sql", "returned"),
    [
        ("INSERT INTO {stock} VALUES (9, 'new', 1, 0.5) RETURNING *", [(9, "new", 1, 0.5)]),
        ("UPDATE {stock} SET price = price + 1 WHERE id < 3 RETURNING id, price", [(1, 2.0), (2, 3.0)]),
        ("DELETE FROM {stock} WHERE id = 3 RETURNING name, price", [("cy", 3.0)]),
        (
            MERGE + " RETURNING merge_action, t.id, t.price",
            [("DELETE", 2, 2.0), ("INSERT", 4, 4.0), ("UPDATE", 1, 10.0)],
        ),
        (
            "UPDATE {stock} t SET price = s.price FROM {deliveries} s WHERE t.id = s.id RETURNING t.id, t.price",
            [(1, 9.0), (2, 0.0)],
        ),
        ("UPDATE {stock} SET price = 0 WHERE id = 99 RETURNING id", []),
    ],
    ids=["insert", "update", "delete", "merge", "update from", "no rows"],
)
def test_returning(served: Served, sql: str, returned: list[tuple[Any, ...]]) -> None:
    assert sorted(served.start().run(sql)) == returned


# Transactions


@pytest.mark.parametrize("end", ["COMMIT", "ROLLBACK", "disconnect"])
def test_merge_is_saved_only_by_commit(served: Served, end: str, web: Web) -> None:
    served.start().client.execute("BEGIN")
    served.run(MERGE)
    assert served.stored() == STOCK
    if end == "disconnect":
        served.client.close()
        web.wait_until_clients_left(served.url)
    else:
        run_within(served.client, end)
    merged = [(1, "ann", 5, 10.0), (3, "cy", 2, 3.0), (4, "dee", 7, 4.0)]
    assert served.stored() == (merged if end == "COMMIT" else STOCK)


# Grants


def test_merge_reaches_only_granted_rows(served: Served) -> None:
    """Row 2 would be deleted, and may not be; row 1 is updated."""
    served.start(select=True, insert=True, update=True, delete="id = 3").run(MERGE)
    assert served.stored() == [(1, "ann", 5, 10.0), (2, "bob", 8, 2.0), (3, "cy", 2, 3.0), (4, "dee", 7, 4.0)]


@pytest.mark.parametrize(
    ("grants", "policy"),
    [({"insert": "price < 4"}, "insert policy"), ({"update": "price < 10"}, "update policy")],
    ids=["insert", "update"],
)
def test_merge_keeps_to_the_policy(served: Served, grants: dict[str, str], policy: str) -> None:
    """It inserts a row priced 4, and updates one to 10."""
    with pytest.raises(duckdb.Error, match=policy):
        served.start(**{**ALL, **grants}).run(MERGE)
    assert served.stored() == STOCK


def test_returning_does_not_show_a_hidden_row(served: Served) -> None:
    served.start(**{**ALL, "select": "price < 5"})
    with pytest.raises(duckdb.Error, match="select policy"):
        served.run("INSERT INTO {stock} VALUES (9, 'new', 1, 50.0) RETURNING id")
    assert served.stored() == STOCK
    served.run("INSERT INTO {stock} VALUES (9, 'new', 1, 50.0)")
    assert served.stored() == [*STOCK, (9, "new", 1, 50.0)]


def test_update_from_does_not_reach_a_hidden_row(served: Served) -> None:
    served.start(**{**ALL, "select": "id <> 1"})
    sql = "UPDATE {stock} t SET price = 0 FROM {deliveries} s WHERE t.id = s.id"
    assert served.run(sql) == [(1,)]
    assert served.stored() == [(1, "ann", 5, 1.0), (2, "bob", 8, 0.0), (3, "cy", 2, 3.0)]


# What only a Python table refuses


@pytest.fixture
def python(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> Callable[..., Python]:
    def start(merges: bool) -> Python:
        held = Python(ALL, merges)
        held.database.set_grants(held.grants)
        server.add("PY", held.database)
        client.execute(f"ATTACH 'n6k://{server_url}' AS PY (TYPE n6k)")
        return held

    return start


def test_mixed_merge_needs_the_merge_hook(python: Callable[..., Python], client: duckdb.DuckDBPyConnection) -> None:
    held = python(merges=False)
    names = {"stock": "PY.main.stock", "deliveries": "PY.main.deliveries"}
    with pytest.raises(duckdb.Error, match="merge hook"):
        run_within(client, MERGE.format(**names))
    assert held.stored() == STOCK
    only_updates = (
        "MERGE INTO PY.main.stock t USING PY.main.deliveries s ON t.id = s.id WHEN MATCHED THEN UPDATE SET price = 0"
    )
    run_within(client, only_updates)
    assert held.calls == ["update"]


def test_returning_a_column_left_out_is_refused(
    python: Callable[..., Python], client: duckdb.DuckDBPyConnection
) -> None:
    held = python(merges=True)
    with pytest.raises(duckdb.Error, match="every column a value"):
        run_within(client, "INSERT INTO PY.main.stock (id, name) VALUES (9, 'new') RETURNING id, qty")
    assert held.stored() == STOCK
