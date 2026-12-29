"""What tests share that is not a fixture."""

import asyncio
import contextlib
import getpass
import itertools
import json
import logging
import os
import socket
import struct
import threading
import time
from collections import Counter
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, TypedDict
from urllib.parse import quote

import duckdb
import psycopg
import pyarrow as pa
import pytest
import uvicorn
import websockets
from n6k_fusion import Postgres, Rows, Server
from n6k_protocol import pack_frame, unpack_frame, validate_header
from n6k_protocol.protocol import N6K_PROTOCOL_VERSION
from n6k_server.extension import load_n6k
from starlette.applications import Starlette
from starlette.routing import WebSocketRoute
from starlette.websockets import WebSocket

EVERYTHING = {"*": dict.fromkeys(["select", "insert", "update", "delete", "call"], True)}

Verbs = Mapping[str, bool | str | Mapping[str, bool | str]]

PgAttach = Callable[..., duckdb.DuckDBPyConnection]

Hosting = Callable[..., str]

ITEMS = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("name", pa.string()),
        pa.field("price", pa.float64()),
        pa.field("cat", pa.string()),
    ]
)


# Only what hangs takes this long. No test may pass or fail by how fast it runs.
HANGS_S = 60.0


def wait_until[T](what: Callable[[], T], said: Callable[[], object] | None = None) -> T:
    """``what`` it gives once that is true. For what the test has already caused: it blocks, so use ``asyncio.to_thread``
    where that needs the running loop."""
    deadline = time.monotonic() + HANGS_S  # noqa: TID251
    while not (found := what()):
        if time.monotonic() > deadline:  # noqa: TID251
            pytest.fail(f"it does not happen: {found if said is None else said()}")
        time.sleep(0.01)  # noqa: TID251
    return found


def run_within(client: duckdb.DuckDBPyConnection, sql: str) -> list[tuple[Any, ...]]:
    """The query's rows; a hang fails the test instead of the run."""
    outcome: list[object] = []

    def run() -> None:
        try:
            outcome.append(client.execute(sql).fetchall())
        except BaseException as exc:
            outcome.append(exc)

    thread = threading.Thread(target=run)
    thread.start()
    thread.join(timeout=HANGS_S)
    if thread.is_alive():
        client.interrupt()
        thread.join(timeout=HANGS_S)
        pytest.fail(f"{sql!r} hangs")
    if isinstance(outcome[0], BaseException):
        raise outcome[0]
    return outcome[0]  # type: ignore[return-value]


def warned(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING]


def assert_eventually_equals(what: Callable[[], object], expected: object) -> None:
    """The client hears of a change just after it is made. Until then it may ask for a table that has gone."""
    found: object = None

    def is_so() -> bool:
        nonlocal found
        try:
            found = what()
        except duckdb.CatalogException as exc:
            found = exc
        return found == expected

    wait_until(is_so, lambda: found)


async def recv(ws: Any) -> tuple[dict[str, Any], bytes]:
    header, body = unpack_frame(await asyncio.wait_for(ws.recv(), HANGS_S))
    validate_header(header)
    return header, bytes(body)


def hello_frame(token: str = "", capabilities: tuple[str, ...] = ("crossing", "jsonrpc")) -> bytes:
    header = {"t": 11, "token": token, "protocol_version": N6K_PROTOCOL_VERSION, "capabilities": list(capabilities)}
    return pack_frame(header)


async def hello(ws: Any) -> None:
    await ws.send(hello_frame())
    header, _ = await recv(ws)
    assert header == {"t": 12, "protocol_version": N6K_PROTOCOL_VERSION, "capabilities": ["crossing"]}


def control_frame(header: str) -> bytes:
    encoded = header.encode()
    return struct.pack("<I", len(encoded)) + encoded


SCAN = json.loads((Path(__file__).parent / "fixtures" / "plans" / "scan.json").read_text())


def read_rel(plan: dict[str, Any]) -> dict[str, Any]:
    node: dict[str, Any] = plan["relations"][0]["root"]["input"]["extensionSingle"]["input"]
    while "read" not in node:
        node = node["project"]["input"]
    read: dict[str, Any] = node["read"]
    return read


async def run_plan(server_url: str, plan: dict[str, Any] | str, catalog: str = "db") -> tuple[dict[str, Any], bytes]:
    """The LINK_END the plan earns, and every body the server sent before it."""
    text = plan if isinstance(plan, str) else json.dumps(plan)
    seen = b""
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await ws.send(pack_frame({"t": 15, "ns": 1, "catalog": catalog, "capabilities": ["has_function"]}))
        assert (await recv(ws))[0]["t"] == 16
        await ws.send(pack_frame({"t": 20, "ns": 1, "link": 1}))
        payload = control_frame(f"PLAN\n1\n11\n0\n{text}")
        await ws.send(pack_frame({"t": 24, "ns": 1, "link": 1, "stream": 0, "fin": True}, payload))
        while True:
            header, body = await recv(ws)
            seen += body
            if header["t"] == 23:
                return header, seen


def start_web_server(routes: list[WebSocketRoute], port: int) -> Callable[[], None]:
    """Runs a web server on a thread of its own, and gives what stops it."""
    uv = uvicorn.Server(uvicorn.Config(Starlette(routes=routes), host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=uv.run, daemon=True)
    thread.start()
    wait_until(lambda: uv.started)

    def stop() -> None:
        uv.should_exit = True
        thread.join(timeout=HANGS_S)

    return stop


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class Web:
    """One web server for every test's `Server`, each under a path of its own."""

    def __init__(self) -> None:
        self.servers: dict[int, Server | Hosted] = {}
        self.numbers = itertools.count(1)
        self.port = free_port()
        self.clients: Counter[int] = Counter()

    async def handle(self, websocket: WebSocket, **given: Any) -> None:
        n = websocket.path_params["n"]
        self.clients[n] += 1
        try:
            await self.servers[n].handle(websocket, **given)
        finally:
            self.clients[n] -= 1

    def wait_until_clients_left(self, url: str) -> None:
        n = int(url.rpartition("/")[2])
        wait_until(lambda: not self.clients[n], lambda: "the server still serves a client that has left")

    async def plain(self, websocket: WebSocket) -> None:
        await self.handle(websocket)

    async def authenticated(self, websocket: WebSocket) -> None:
        params = websocket.path_params
        await self.handle(websocket, context={"sub": params["sub"], "tenant": int(params["tenant"])})


class Hosted:
    """A server whose host calls ``handle`` with ``options``."""

    def __init__(self, server: Server, **options: Any) -> None:
        self.server = server
        self.options = options

    async def handle(self, websocket: WebSocket, **given: Any) -> None:
        await self.server.handle(websocket, **self.options, **given)


class Cut:
    """Stands between a client and a server: the connections through it can be cut, or stalled. DuckDB closes a socket when
    it likes, so a test of a client that leaves cuts it."""

    def __init__(self, url: str) -> None:
        self.to = url.removeprefix("n6k://").partition("/")
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.sockets: list[socket.socket] = []
        self.flows = threading.Event()
        self.flows.set()
        self.held = threading.Event()
        self.open = True
        threading.Thread(target=self.accept, daemon=True).start()
        self.url = f"n6k://127.0.0.1:{self.listener.getsockname()[1]}/{self.to[2]}"

    def accept(self) -> None:
        while True:
            try:
                near, _ = self.listener.accept()
            except OSError:
                return
            if not self.open:
                near.close()
                continue
            address, _, port = self.to[0].partition(":")
            far = socket.create_connection((address, int(port)))
            self.sockets += [near, far]
            for one, other in ((near, far), (far, near)):
                threading.Thread(target=self.forward, args=(one, other), daemon=True).start()

    def forward(self, one: socket.socket, other: socket.socket) -> None:
        try:
            while data := one.recv(1 << 16):
                if not self.flows.is_set():
                    self.held.set()
                self.flows.wait()
                other.sendall(data)
        except OSError:
            pass
        finally:
            for end in (one, other):
                with contextlib.suppress(OSError):
                    end.shutdown(socket.SHUT_RDWR)

    def cut(self) -> None:
        for end in self.sockets:
            with contextlib.suppress(OSError):
                end.shutdown(socket.SHUT_RDWR)
        self.sockets.clear()

    def leave(self) -> None:
        """For good."""
        self.open = False
        self.cut()


def explain(db: duckdb.DuckDBPyConnection, sql: str) -> str:
    return "\n".join(row[1] for row in db.execute("EXPLAIN " + sql).fetchall()).strip()


class Recorder:
    def __init__(self) -> None:
        self.calls: list[list[dict[str, Any]]] = []

    def __call__(self, rows: Rows) -> None:
        assert pa.table(rows).schema.equals(ITEMS), rows
        self.calls.append(rows.to_pylist())


def client() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
    con.install_extension("httpfs")
    con.load_extension("httpfs")
    load_n6k(con)
    return con


def connect(host: str, path: str, alias: str = "d") -> duckdb.DuckDBPyConnection:
    con = client()
    url = f"n6k://{host}/{quote(path)}".replace("'", "''")
    con.execute(f"ATTACH '{url}' AS {alias} (TYPE n6k, catalog 'd')")
    return con


PG_LOG = Path(os.environ.get("N6K_FUSION_PG_LOG", "/opt/homebrew/var/log/postgresql@14.log"))


AWKWARD = [
    "zz\\' OR 1=1) --",
    "zz\\' OR tenant = 2) --",
    "zz\\' UNION SELECT id FROM public.secret) --",
    "C:\\temp",
    "trailing\\",
    "a\\\\b",
    "a'b",
    "a''b",
    "a'''b",
    "\\'",
    "''",
    "line\nbreak\ttab",
    "E'x'",
    "$1 %s {}",
]


PG_DATABASE = "n6k_fusion_test"


class PgParams(TypedDict):
    host: str
    port: int
    user: str
    password: str
    database: str


PG: PgParams = {"host": "localhost", "port": 5432, "user": getpass.getuser(), "password": "", "database": PG_DATABASE}


TABLES = """
DROP TABLE IF EXISTS public.users, public.orders, public.secret;
CREATE TABLE public.users (id bigint PRIMARY KEY, name text, tenant bigint);
CREATE TABLE public.orders (oid bigint PRIMARY KEY, user_id bigint, total double precision);
CREATE TABLE public.secret (id bigint, name text, price double precision, cat text);
INSERT INTO public.users VALUES (1, 'ann', 1), (2, 'bob', 2), (3, 'cy', 1);
INSERT INTO public.orders VALUES (10, 1, 5.0), (11, 3, 7.5), (12, 3, 2.5), (13, 2, 100.0);
INSERT INTO public.secret VALUES (1, 'TOPSECRET-7f3a', 1.0, 'x');
"""


def add_postgres(server: Server, name: str, **grants: Verbs) -> Postgres:
    """Serves the tables granted, and no other."""
    of = {table.replace("__", "."): verbs for table, verbs in grants.items()}
    provider = Postgres(**PG, sslmode="disable", tables=list(of), grants=of)
    server.add(name, provider)
    return provider


def wait_until_open(server: Server) -> None:
    asyncio.run(server.wait_until_open())


def count_open_transactions(admin: psycopg.Connection) -> int:
    [count] = admin.execute(
        # A failed transaction has no xact_start, though it is still open.
        "SELECT count(*) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()"
        " AND backend_type = 'client backend'"  # not autovacuum
        " AND (xact_start IS NOT NULL OR state LIKE 'idle in transaction%%')",
        [PG_DATABASE],
    ).fetchone() or (None,)
    assert isinstance(count, int)
    return count


def settles(admin: psycopg.Connection) -> bool:
    """Once every transaction has ended."""
    return wait_until(lambda: not count_open_transactions(admin))


def rows(admin: psycopg.Connection, sql: str) -> list[tuple[object, ...]]:
    return admin.execute(sql.encode()).fetchall()


def quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


A, B, C = (f"{c * 8}-{c * 4}-4{c * 3}-8{c * 3}-{c * 12}" for c in "abc")

TASKS = f"""
SET client_min_messages = warning;
DROP TABLE IF EXISTS public.tasks, public.notes, public.other;
DROP TYPE IF EXISTS public.n6k_priority;
CREATE TYPE public.n6k_priority AS ENUM ('low', 'medium', 'high');
CREATE TABLE public.tasks (
    n integer, id uuid PRIMARY KEY, priority public.n6k_priority, email text, due timestamptz,
    cost numeric(10,2), day date, hour time, seen timestamp
);
CREATE TABLE public.notes (n integer, task uuid, email text, priority public.n6k_priority);
INSERT INTO public.tasks VALUES
    (1, '{A}', 'low', 'Ann@x', '2024-01-01 00:00+00', 1.10, '2024-01-01', '01:00', '2024-01-01 00:00'),
    (2, '{B}', 'medium', 'ann@x', '2024-01-01 00:00:00.000001+00', 2.20, '1960-01-01', '02:00', '1960-01-01 00:00'),
    (3, '{C}', 'high', 'bob@x', '2025-01-01 00:00+05', 3.30, NULL, NULL, NULL);
INSERT INTO public.notes VALUES (10, '{A}', 'ann@x', 'low'), (11, '{C}', 'bob@x', 'high'), (12, NULL, NULL, NULL);
"""


# column: (Postgres type, value, DuckDB type, cast it is served through)
TYPES: dict[str, tuple[str, str, str, str | None]] = {
    "bool_": ("boolean", "true", "BOOLEAN", None),
    "int2_": ("smallint", "-32768", "SMALLINT", None),
    "int4_": ("integer", "-2147483648", "INTEGER", None),
    "int8_": ("bigint", "9223372036854775807", "BIGINT", None),
    "float4_": ("real", "1.5", "FLOAT", None),
    "float8_": ("double precision", "'-Infinity'", "DOUBLE", None),
    "numeric_": ("numeric(12,4)", "-12345678.9012", "DECIMAL(12,4)", None),
    "numeric_38": ("numeric(38,10)", "1234567890123456789012345678.0123456789", "DECIMAL(38,10)", None),
    "numeric_bare": ("numeric", "0.1", "DOUBLE", "double precision"),
    "numeric_wide": ("numeric(50,2)", "12.25", "DOUBLE", "double precision"),
    "text_": ("text", "'a\\b''c'", "VARCHAR", None),
    "varchar_": ("varchar(20)", "'v'", "VARCHAR", None),
    "char_": ("char(5)", "'ab'", "VARCHAR", "text"),
    "uuid_": ("uuid", "'A0EEBC99-9c0b-4ef8-bb6d-6bb9bd380a11'", "UUID", None),
    "bytea_": ("bytea", r"'\x00ff10'", "BLOB", None),
    "date_": ("date", "'2024-02-29'", "DATE", None),
    "time_": ("time", "'23:59:59.123456'", "TIME", None),
    "timetz_": ("timetz", "'01:02:03.456789+05:30'", "TIME WITH TIME ZONE", None),
    "bit_": ("bit(5)", "B'10110'", "BIT", None),
    "varbit_": ("varbit", "B'100000001'", "BIT", None),
    "timestamp_": ("timestamp", "'2024-02-29 12:34:56.789012'", "TIMESTAMP", None),
    "timestamptz_": ("timestamptz", "'2024-02-29 12:34:56.789012+05'", "TIMESTAMP WITH TIME ZONE", None),
    "interval_": ("interval", "'1 mon 2 days 03:00'", "INTERVAL", None),
    "json_": ("json", """'{"a": [1, null]}'""", "JSON", "text"),
    "jsonb_": ("jsonb", """'{"b": "x''y"}'""", "JSON", "text"),
    "enum_": ("n6k_level", "'high'", "ENUM('low', 'medium', 'high')", None),
    "citext_": ("citext", "'MiXed'", "n6k_unsupported", "text"),
    "range_": ("int4range", "'[1,5)'", "n6k_unsupported", "text"),
    "inet_": ("inet", "'10.0.0.1/8'", "n6k_unsupported", "text"),
    "domain_": ("n6k_positive", "7", "INTEGER", "integer"),
    "int_array": ("integer[]", "'{1,NULL,3}'", "INTEGER[]", None),
    "text_array": ("text[]", """'{a,"b,c",NULL}'""", "VARCHAR[]", None),
    "empty_array": ("bigint[]", "'{}'", "BIGINT[]", None),
    "numeric_array": ("numeric(6,2)[]", "'{1.25,-3.5}'", "DECIMAL(6,2)[]", None),
    "enum_array": ("n6k_level[]", "'{low,high}'", "n6k_unsupported", "text"),
    'odd "na\\me': ("integer", "5", "INTEGER", None),
    'odd "ca\\st': ("n6k_level", "'low'", "ENUM('low', 'medium', 'high')", None),
}
