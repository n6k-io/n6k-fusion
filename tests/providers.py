"""Each kind of provider, holding `main.items`, and what it holds afterwards."""

from collections.abc import Callable
from functools import cache
from typing import Any, ClassVar, Protocol

import n6k_fusion
import psycopg
import pyarrow as pa
import pytest
from helpers import EVERYTHING, ITEMS, PG, PG_DATABASE, listening, start_web_server
from n6k_fusion import CustomProvider, N6kRemote, Postgres, PythonDatabase, Rows, Server
from starlette.routing import WebSocketRoute
from starlette.websockets import WebSocket

Row = tuple[int, str | None, float | None, str | None]
Grants = dict[str, dict[str, Any]]
SECRET = "TOPSECRET-7f3a"


class Provider(Protocol):
    transactional: bool

    def make(self, rows: list[Row]) -> n6k_fusion.Provider:
        """Serves `main.items`, holding `rows`, and `main.hidden`, holding SECRET."""

    def stored(self) -> list[Row]:
        """What `main.items` holds, by id."""


def table_of(rows: list[Row]) -> pa.Table:
    columns = list(zip(*rows, strict=True)) or [()] * len(ITEMS)
    return pa.table([pa.array(c, f.type) for c, f in zip(columns, ITEMS, strict=True)], schema=ITEMS)


class RowStore:
    """Rows that write hooks change, as a host's own store would."""

    def __init__(self, rows: list[Row]) -> None:
        self.rows = {row[0]: dict(zip(ITEMS.names, row, strict=True)) for row in rows}

    def table(self) -> pa.Table:
        return pa.Table.from_pylist(list(self.rows.values()), schema=ITEMS)

    def insert(self, rows: Rows) -> None:
        self.rows.update({row["id"]: row for row in rows.to_pylist()})

    def update(self, rows: Rows, columns: list[str]) -> None:
        for row in rows.to_pylist():
            self.rows[row["id"]].update({c: row[c] for c in columns})

    def delete(self, keys: Rows) -> None:
        for key in keys.to_pylist():
            del self.rows[key["id"]]


HIDDEN = table_of([(1, SECRET, 1.0, "x")])


class InMemoryCase:
    transactional = False

    def __init__(self) -> None:
        self.held = RowStore([])

    def stored(self) -> list[Row]:
        return sorted(tuple(row.values()) for row in self.held.rows.values())  # type: ignore[misc]


class FunctionTables(InMemoryCase):
    def make(self, rows: list[Row]) -> n6k_fusion.Provider:
        held = self.held = RowStore(rows)
        database = PythonDatabase()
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


class Computed(CustomProvider):
    def __init__(self, held: RowStore) -> None:
        super().__init__(grants=EVERYTHING)
        self.held = held

    def tables(self) -> dict[str, pa.Schema]:
        return {"main.items": ITEMS, "main.hidden": ITEMS}

    def primary_keys(self) -> dict[str, list[str]]:
        return {"main.items": ["id"], "main.hidden": ["id"]}

    def scan(self, table: str, columns: list[str], filters: list[tuple[str, str, object]]) -> pa.Table:
        return (self.held.table() if table == "main.items" else HIDDEN).select(columns)

    def insert(self, table: str, rows: Rows) -> None:
        assert table == "main.items"
        self.held.insert(rows)

    def update(self, table: str, rows: Rows, columns: list[str]) -> None:
        assert table == "main.items"
        self.held.update(rows, columns)

    def delete(self, table: str, keys: Rows) -> None:
        assert table == "main.items"
        self.held.delete(keys)


class Subclass(InMemoryCase):
    def make(self, rows: list[Row]) -> n6k_fusion.Provider:
        self.held = RowStore(rows)
        return Computed(self.held)


class InPostgres:
    transactional = True

    def connect(self) -> psycopg.Connection:
        return psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"], autocommit=True)

    def make(self, rows: list[Row]) -> n6k_fusion.Provider:
        with self.connect() as conn:
            conn.execute("""
                SET client_min_messages = warning;
                SET lock_timeout = '60s';
                CREATE SCHEMA IF NOT EXISTS main;
                DROP TABLE IF EXISTS main.items, main.hidden;
                CREATE TABLE main.items (id bigint PRIMARY KEY, name text, price double precision, cat text);
                CREATE TABLE main.hidden (LIKE main.items);
            """)
            with conn.cursor() as cursor:
                cursor.executemany("INSERT INTO main.items VALUES (%s, %s, %s, %s)", rows)
                cursor.execute("INSERT INTO main.hidden VALUES (1, %s, 1, 'x')", [SECRET])
        return Postgres(**PG, sslmode="disable", tables=["main.items", "main.hidden"], grants=EVERYTHING)

    def stored(self) -> list[Row]:
        with self.connect() as conn:
            return conn.execute("SELECT * FROM main.items ORDER BY id").fetchall()


inner_servers: list[Server] = []


async def close_inner() -> None:
    """Those that a provider made, which a test does not see."""
    while inner_servers:
        await inner_servers.pop().close()


class OfServer:
    """What a server serves, served again by the test's."""

    def __init__(self, held: Provider) -> None:
        self.held = held
        self.transactional = held.transactional

    def make(self, rows: list[Row]) -> n6k_fusion.Provider:
        inner = Server()
        inner_servers.append(inner)
        inner.add("inner", self.held.make(rows))
        return inner.provider("inner")

    def stored(self) -> list[Row]:
        return self.held.stored()


class OfN6k:
    """What a server serves, served again by the test's, which reaches it as any client does."""

    remotes: ClassVar[dict[int, Server]] = {}

    def __init__(self, held: Provider) -> None:
        self.held = held
        self.transactional = held.transactional

    @classmethod
    @cache
    def start_server_once(cls) -> int:
        async def serve(websocket: WebSocket) -> None:
            await cls.remotes[websocket.path_params["n"]].handle(websocket)

        listener = listening()
        start_web_server([WebSocketRoute("/{n:int}/ws", serve)], listener)
        port: int = listener.getsockname()[1]
        return port

    def make(self, rows: list[Row]) -> n6k_fusion.Provider:
        remote, n = Server(), len(self.remotes)
        remote.add("remote", self.held.make(rows))
        self.remotes[n] = remote
        inner_servers.append(remote)
        return N6kRemote(f"n6k://127.0.0.1:{self.start_server_once()}/{n}").provider("remote", grants=EVERYTHING)

    def stored(self) -> list[Row]:
        return self.held.stored()


PROVIDERS: dict[str, Callable[[], Provider]] = {
    "functions": FunctionTables,
    "subclass": Subclass,
    "postgres": InPostgres,
    "server of functions": lambda: OfServer(FunctionTables()),
    "server of postgres": lambda: OfServer(InPostgres()),
    "n6k of functions": lambda: OfN6k(FunctionTables()),
    "n6k of postgres": lambda: OfN6k(InPostgres()),
}
