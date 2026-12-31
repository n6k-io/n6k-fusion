import asyncio
import logging
import os
import re
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import duckdb
import helpers
import psycopg
import pytest
from helpers import (
    MYSQL_DATABASE,
    PG,
    PG_DATABASE,
    PG_LOG,
    TABLES,
    TASKS,
    TYPES,
    Cut,
    Hosted,
    Logs,
    PgAttach,
    Verbs,
    Web,
    add_postgres,
    quote_identifier,
)
from n6k_fusion import PythonDatabase, Server
from n6k_remotes import DATA, Kept, OfDuckDB
from providers import PROVIDERS, Provider, close_inner
from starlette.routing import WebSocketRoute

os.environ.setdefault(
    "N6K_EXTENSION_DIR",
    str(Path(__file__).resolve().parents[2] / "duckdb-n6k-protocol/build/release/extension"),
)


@pytest.fixture
def database() -> PythonDatabase:
    return PythonDatabase()


@pytest.fixture
def make_server() -> Iterator[Callable[..., Server]]:
    """Closed after the test: those that hold connections to Postgres would together use them all."""
    made: list[Server] = []

    def make_server(**options: Any) -> Server:
        made.append(Server(**options))
        return made[-1]

    async def close() -> None:
        await asyncio.gather(*(server.close() for server in made))

    yield make_server
    asyncio.run(close())


@pytest.fixture
def server(database: PythonDatabase, make_server: Callable[..., Server]) -> Server:
    """Serves ``database`` as ``db``."""
    server = make_server()
    server.add("db", database)
    return server


@pytest.fixture
def logs() -> Iterator[Logs]:
    logs, logger = Logs(), logging.getLogger("n6k_fusion")
    level = logger.level
    logger.addHandler(logs)
    logger.setLevel(logging.DEBUG)
    yield logs
    logger.removeHandler(logs)
    logger.setLevel(level)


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
    stop = helpers.start_web_server(routes, web.listener)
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
        conn.execute("SET lock_timeout = '60s'")
        conn.execute(TABLES)
    yield


@pytest.fixture
def reset_mysql() -> None:
    helpers.run_mysql(f"""
        DROP DATABASE IF EXISTS {MYSQL_DATABASE};
        CREATE DATABASE {MYSQL_DATABASE};
        USE {MYSQL_DATABASE};
        CREATE TABLE orders (id bigint PRIMARY KEY, tenant bigint, name text);
        INSERT INTO orders VALUES (1, 1, 'ann'), (2, 2, 'bob'), (3, 1, 'cy');
        CREATE VIEW order_names AS SELECT name FROM orders;
    """)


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
def provider(request: pytest.FixtureRequest) -> Iterator[Provider]:
    if "postgres" in request.param:
        request.getfixturevalue("reset_postgres")
    yield PROVIDERS[request.param]()
    asyncio.run(close_inner())


@pytest.fixture(scope="module")
def duckdb_server() -> Iterator[OfDuckDB]:
    remote = OfDuckDB()
    yield remote
    remote.stop()


@pytest.fixture
def of_duckdb(duckdb_server: OfDuckDB) -> OfDuckDB:
    duckdb_server.reset()
    return duckdb_server


@pytest.fixture
def remote_hosts(web: Web) -> Iterator[Callable[[Server], str]]:
    numbers: list[int] = []

    def serve(server: Server) -> str:
        numbers.append(next(web.numbers))
        web.servers[numbers[-1]] = server
        return f"n6k://127.0.0.1:{web.port}/{numbers[-1]}"

    yield serve
    for number in numbers:
        web.servers.pop(number, None)


@pytest.fixture(params=["fusion", pytest.param("duckdb", marks=pytest.mark.integration)])
def url(
    request: pytest.FixtureRequest, remote_hosts: Callable[[Server], str], make_server: Callable[..., Server]
) -> str:
    if request.param == "duckdb":
        remote: OfDuckDB = request.getfixturevalue("of_duckdb")
        return remote.serve()
    server = make_server()
    server.add("src", Kept().functions)
    return remote_hosts(server)


@pytest.fixture
def local() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS d")
    for name, rows in DATA.items():
        con.register("given", rows)
        con.execute(f"CREATE TABLE d.{name} AS FROM given")
    return con


@pytest.fixture
def through() -> Iterator[Callable[[str], Cut]]:
    made: list[Cut] = []

    def through(url: str) -> Cut:
        made.append(Cut(url))
        return made[-1]

    yield through
    for cut in made:
        cut.flows.set()
        cut.listener.close()
        cut.cut()
