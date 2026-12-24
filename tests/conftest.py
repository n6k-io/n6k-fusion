import gc
import itertools
import os
import re
import time
from collections import Counter
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import duckdb
import helpers
import psycopg
import pytest
from helpers import (
    PG,
    PG_DATABASE,
    PG_LOG,
    TABLES,
    TASKS,
    TYPES,
    PgAttach,
    Verbs,
    add_postgres,
    quote_identifier,
)
from n6k_fusion import PythonDatabase, Server
from providers import PROVIDERS, Provider
from starlette.routing import WebSocketRoute
from starlette.websockets import WebSocket

os.environ.setdefault(
    "N6K_EXTENSION_DIR",
    str(Path(__file__).resolve().parents[2] / "duckdb-n6k-protocol/build/release/extension"),
)


@pytest.fixture
def database() -> PythonDatabase:
    return PythonDatabase()


@pytest.fixture(autouse=True)
def collect_servers_after_postgres_test(request: pytest.FixtureRequest) -> Iterator[None]:
    """A server keeps its Postgres connections until collected; the tests together would use them all."""
    yield
    if "reset_postgres" in request.fixturenames:
        gc.collect()


@pytest.fixture
def server(database: PythonDatabase) -> Server:
    """Serves ``database`` as ``db``."""
    server = Server()
    server.add("db", database)
    return server


class Web:
    """One web server for every test's `Server`, each under a path of its own."""

    def __init__(self) -> None:
        self.servers: dict[int, Server | Hosted] = {}
        self.numbers = itertools.count(1)
        self.port = helpers.free_port()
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
        deadline = time.monotonic() + 5
        while self.clients[n]:
            assert time.monotonic() < deadline, "the server still serves a client that has left"
            time.sleep(0.01)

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


@pytest.fixture
def hosting(web: Web, server: Server) -> Iterator[Callable[..., str]]:
    """Serves ``server`` with options for ``handle``, and gives where."""
    numbers: list[int] = []

    def hosting(**options: Any) -> str:
        numbers.append(next(web.numbers))
        web.servers[numbers[-1]] = Hosted(server, **options)
        return f"127.0.0.1:{web.port}/{numbers[-1]}"

    yield hosting
    for number in numbers:
        del web.servers[number]


@pytest.fixture(scope="session")
def web() -> Iterator[Web]:
    web = Web()
    routes = [
        WebSocketRoute("/{n:int}/ws", web.plain),
        WebSocketRoute("/{n:int}/anon/ws", web.plain),
        WebSocketRoute("/{n:int}/{sub}/{tenant}/ws", web.authenticated),
    ]
    stop = helpers.start_web_server(routes, web.port)
    yield web
    stop()


@pytest.fixture
def server_url(web: Web, server: Server) -> Iterator[str]:
    n = next(web.numbers)
    web.servers[n] = server
    yield f"127.0.0.1:{web.port}/{n}"
    del web.servers[n]


@pytest.fixture
def host(server_url: str) -> str:
    """Stands in for a host that authenticated each client: `/<sub>/<tenant>/ws` is served with
    context `{"sub": <sub>, "tenant": <tenant>}`; `/anon/ws` with none."""
    return server_url


@pytest.fixture
def client() -> Iterator[duckdb.DuckDBPyConnection]:
    con = helpers.client()
    yield con
    con.close()


@pytest.fixture
def reset_postgres() -> Iterator[None]:
    with psycopg.connect(host=PG["host"], dbname="postgres", user=PG["user"], autocommit=True) as admin:
        exists = admin.execute("SELECT 1 FROM pg_database WHERE datname = %s", [PG_DATABASE]).fetchone()
        if exists is None:
            admin.execute(f"CREATE DATABASE {PG_DATABASE}")
        # Statements on this test database only, so tests can read what reached Postgres.
        admin.execute(f"ALTER DATABASE {PG_DATABASE} SET log_statement = 'all'")
    with psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"], autocommit=True) as conn:
        conn.execute("SET lock_timeout = '5s'")
        conn.execute(TABLES)
    yield


@pytest.fixture
def admin(reset_postgres: None) -> Iterator[psycopg.Connection]:
    with psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"], autocommit=True) as conn:
        yield conn


@pytest.fixture
def statements(postgres_log: Callable[[], list[str]]) -> Callable[[], list[str]]:
    """The statements Postgres logged since the fixture began, but those that describe its tables."""
    return lambda: [line for line in postgres_log() if "pg_" not in line]


@pytest.fixture
def postgres_log() -> Callable[[], list[str]]:
    if not PG_LOG.exists():
        pytest.fail(f"{PG_LOG} is not readable; these tests read the statements Postgres logs")
    start = PG_LOG.stat().st_size

    def read() -> list[str]:
        with PG_LOG.open(errors="replace") as log:
            log.seek(start)
            lines = log.read().splitlines()
        # A statement's later lines do not begin with a time.
        entries: list[str] = []
        for line in lines:
            if entries and not re.match(r"\d{4}-\d\d-\d\d ", line):
                entries[-1] += "\n" + line
            else:
                entries.append(line)
        return [entry for entry in entries if "statement: " in entry or "execute " in entry]

    return read


@pytest.fixture
def pg_attach(
    admin: psycopg.Connection, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> Iterator[PgAttach]:
    """Serves the tables granted as ``pg``; ``public.log`` has defaults and a trigger."""
    admin.execute("SET client_min_messages = warning")
    admin.execute("""
        DROP TABLE IF EXISTS public.log, public.child, public.twin;
        CREATE TABLE public.log (
            id bigint GENERATED BY DEFAULT AS IDENTITY, note text, tenant bigint DEFAULT 1,
            short varchar(3), at timestamptz DEFAULT now()
        );
        CREATE OR REPLACE FUNCTION public.n6k_steal_tenant() RETURNS trigger LANGUAGE plpgsql AS
            $$ BEGIN IF NEW.note = 'steal' THEN NEW.tenant := 2; END IF; RETURN NEW; END $$;
        CREATE TRIGGER n6k_steal_tenant BEFORE INSERT OR UPDATE ON public.log FOR EACH ROW EXECUTE FUNCTION public.n6k_steal_tenant();
    """)

    def attach(**grants: Verbs) -> duckdb.DuckDBPyConnection:
        add_postgres(server, "pg", **grants)
        client.execute(f"ATTACH 'n6k://{server_url}' AS pg (TYPE n6k)")
        return client

    yield attach


@pytest.fixture
def typed(
    reset_postgres: None, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> Iterator[psycopg.Connection]:
    """``public.types``: a row of values, then a row of nulls."""
    with psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"], autocommit=True) as conn:
        conn.execute("SET client_min_messages = warning")
        conn.execute("CREATE EXTENSION IF NOT EXISTS citext")
        conn.execute("DROP TABLE IF EXISTS public.types, public.moments, public.grid")
        conn.execute("DROP TYPE IF EXISTS public.n6k_level; DROP DOMAIN IF EXISTS public.n6k_positive")
        conn.execute("CREATE TYPE public.n6k_level AS ENUM ('low', 'medium', 'high')")
        conn.execute("CREATE DOMAIN public.n6k_positive AS integer CHECK (VALUE > 0)")
        columns = ", ".join(f"{quote_identifier(name)} {spec[0]}" for name, spec in TYPES.items())
        values = ", ".join(spec[1] for spec in TYPES.values())
        conn.execute(f"CREATE TABLE public.types (n integer, {columns})".encode())
        conn.execute(f"INSERT INTO public.types VALUES (1, {values}), (2{', NULL' * len(TYPES)})".encode())
        yield conn


@pytest.fixture
def tasks(
    reset_postgres: None, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> Iterator[psycopg.Connection]:
    with psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"], autocommit=True) as conn:
        conn.execute(TASKS)
        add_postgres(server, "pg", public__tasks={"select": True}, public__notes={"select": True})
        client.execute(f"ATTACH 'n6k://{server_url}' AS pg (TYPE n6k)")
        client.execute("SET TimeZone = 'UTC'")
        yield conn


@pytest.fixture(params=PROVIDERS)
def provider(request: pytest.FixtureRequest) -> Provider:
    if "postgres" in request.param:
        request.getfixturevalue("reset_postgres")
    return PROVIDERS[request.param]()
