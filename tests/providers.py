"""What `test_provider_contract.py` needs of each kind of provider: a table, and what it holds afterwards."""

from typing import Any, Protocol

import psycopg
import pyarrow as pa
import pytest

from n6k_fusion import Database, Postgres

from test_postgres import PG, PG_DATABASE, pg_tables  # noqa: F401  (a fixture)
from test_writes import ITEMS

Row = tuple[int, str | None, float | None, str | None]
Grants = dict[str, dict[str, bool | str]]
SECRET = "TOPSECRET-7f3a"


class Provider(Protocol):
    transactional: bool

    def make(self, rows: list[Row], grants: Grants, **options: Any) -> Database:
        """Serves `main.items`, holding `rows`, and `main.hidden`, holding SECRET."""

    def stored(self) -> list[Row]:
        """What `main.items` holds, by id."""


def table_of(rows: list[Row]) -> pa.Table:
    columns = list(zip(*rows, strict=True)) or [()] * len(ITEMS)
    return pa.table([pa.array(c, f.type) for c, f in zip(columns, ITEMS, strict=True)], schema=ITEMS)


class Held:
    """Rows that write hooks change, as a host's own store would."""

    def __init__(self, rows: list[Row]) -> None:
        self.rows = {row[0]: dict(zip(ITEMS.names, row, strict=True)) for row in rows}

    def table(self) -> pa.Table:
        return pa.Table.from_pylist(list(self.rows.values()), schema=ITEMS)

    def insert(self, rows: pa.Table) -> None:
        self.rows.update({row["id"]: row for row in rows.to_pylist()})

    def update(self, rows: pa.Table, columns: list[str]) -> None:
        for row in rows.to_pylist():
            self.rows[row["id"]].update({c: row[c] for c in columns})

    def delete(self, keys: pa.Table) -> None:
        for key in keys.to_pylist():
            del self.rows[key["id"]]


HIDDEN = table_of([(1, SECRET, 1.0, "x")])


class OfHeld:
    transactional = False

    def __init__(self) -> None:
        self.held = Held([])

    def stored(self) -> list[Row]:
        return sorted(tuple(row.values()) for row in self.held.rows.values())  # type: ignore[misc]


class FunctionTables(OfHeld):
    def make(self, rows: list[Row], grants: Grants, **options: Any) -> Database:
        held = self.held = Held(rows)
        database = Database(grants=grants, **options)
        database.table(
            "main.items",
            held.table,
            primary_keys=["id"],
            on_insert=held.insert,
            on_update=held.update,
            on_delete=held.delete,
        )
        database.table("main.hidden", lambda: HIDDEN, on_insert=lambda rows: pytest.fail("a write to main.hidden"))
        return database


class Computed(Database):
    def __init__(self, held: Held, **options: Any) -> None:
        super().__init__(**options)
        self.held = held

    def tables(self) -> dict[str, pa.Schema]:
        return {"main.items": ITEMS, "main.hidden": ITEMS}

    def primary_keys(self) -> dict[str, list[str]]:
        return {"main.items": ["id"], "main.hidden": ["id"]}

    def scan(self, table: str, columns: list[str], filters: list[tuple[str, str, object]]) -> pa.Table:
        return (self.held.table() if table == "main.items" else HIDDEN).select(columns)

    def insert(self, table: str, rows: pa.Table) -> None:
        assert table == "main.items"
        self.held.insert(rows)

    def update(self, table: str, rows: pa.Table, columns: list[str]) -> None:
        assert table == "main.items"
        self.held.update(rows, columns)

    def delete(self, table: str, keys: pa.Table) -> None:
        assert table == "main.items"
        self.held.delete(keys)


class Subclass(OfHeld):
    def make(self, rows: list[Row], grants: Grants, **options: Any) -> Database:
        self.held = Held(rows)
        return Computed(self.held, grants=grants, **options)


class InPostgres:
    transactional = True

    def connect(self) -> psycopg.Connection:
        return psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"], autocommit=True)

    def make(self, rows: list[Row], grants: Grants, **options: Any) -> Database:
        with self.connect() as conn:
            conn.execute("""
                SET client_min_messages = warning;
                SET lock_timeout = '5s';
                CREATE SCHEMA IF NOT EXISTS main;
                DROP TABLE IF EXISTS main.items, main.hidden;
                CREATE TABLE main.items (id bigint PRIMARY KEY, name text, price double precision, cat text);
                CREATE TABLE main.hidden (LIKE main.items);
            """)
            with conn.cursor() as cursor:
                cursor.executemany("INSERT INTO main.items VALUES (%s, %s, %s, %s)", rows)
                cursor.execute("INSERT INTO main.hidden VALUES (1, %s, 1, 'x')", [SECRET])
        return Postgres(**PG, sslmode="disable", grants=grants, **options)

    def stored(self) -> list[Row]:
        with self.connect() as conn:
            return conn.execute("SELECT * FROM main.items ORDER BY id").fetchall()  # type: ignore[return-value]


PROVIDERS = {"functions": FunctionTables, "subclass": Subclass, "postgres": InPostgres}


@pytest.fixture(params=PROVIDERS)
def provider(request: pytest.FixtureRequest) -> Provider:
    if request.param == "postgres":
        request.getfixturevalue("pg_tables")
    return PROVIDERS[request.param]()
