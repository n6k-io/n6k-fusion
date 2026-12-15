"""A connection's context, given by the host that authenticated it: `$name` in grants, and
`n6k_fusion.context()` inside Python callbacks."""

import threading
import time
from collections.abc import Callable, Iterator

from urllib.parse import quote

import duckdb
import psycopg
import pyarrow as pa
import pyarrow.compute as pc
import pytest
import uvicorn
from starlette.applications import Starlette
from starlette.routing import WebSocketRoute
from starlette.websockets import WebSocket

import n6k_fusion
from n6k_fusion import Database, Server

from conftest import _free_port
from test_attach import run_within
from test_federation import statements  # noqa: F401  (a fixture)
from test_postgres import PG, PG_DATABASE, pg_tables, postgres  # noqa: F401  (pg_tables is a fixture)

DOCS = pa.table(
    {
        "id": pa.array([1, 2, 3, 4], pa.int64()),
        "owner": ["ann", "bob", "ann", "x' OR '1'='1"],
        "tenant": pa.array([1, 1, 2, 2], pa.int64()),
    }
)


@pytest.fixture
def host(server: Server) -> Iterator[str]:
    """Stands in for a host that authenticated each client: `/<sub>/<tenant>/ws` is served with
    context `{"sub": <sub>, "tenant": <tenant>}`; `/anon/ws` with none."""

    async def authenticated(websocket: WebSocket) -> None:
        params = websocket.path_params
        await server.serve(websocket, context={"sub": params["sub"], "tenant": int(params["tenant"])})

    async def anonymous(websocket: WebSocket) -> None:
        await server.serve(websocket)

    app = Starlette(
        routes=[WebSocketRoute("/anon/ws", anonymous), WebSocketRoute("/{sub}/{tenant}/ws", authenticated)]
    )
    port = _free_port()
    uv = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=uv.run, daemon=True)
    thread.start()
    while not uv.started:
        time.sleep(0.05)
    yield f"127.0.0.1:{port}"
    uv.should_exit = True
    thread.join(timeout=10)


def connect(host: str, path: str, alias: str = "d") -> duckdb.DuckDBPyConnection:
    from n6k_server.extension import load_n6k

    con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
    con.install_extension("httpfs")
    con.load_extension("httpfs")
    load_n6k(con)
    url = f"n6k://{host}/{quote(path)}".replace("'", "''")
    con.execute(f"ATTACH '{url}' AS {alias} (TYPE n6k, catalog 'd')")
    return con


@pytest.fixture
def owned(server: Server) -> Callable[[dict[str, dict[str, object]]], None]:
    def add(grants: dict[str, dict[str, object]]) -> None:
        database = Database(grants=grants)
        database.table("main.docs", lambda: DOCS)
        server.add("d", database)

    return add


def ids(con: duckdb.DuckDBPyConnection) -> list[int]:
    return sorted(row[0] for row in run_within(con, "SELECT id FROM d.main.docs"))


def test_each_connection_sees_its_own_rows(owned: Callable[..., None], host: str) -> None:
    owned({"main.docs": {"select": "owner = $sub"}})
    assert ids(connect(host, "ann/1")) == [1, 3]
    assert ids(connect(host, "bob/1")) == [2]


def test_typed_values(owned: Callable[..., None], host: str) -> None:
    owned({"main.docs": {"select": "tenant = $tenant AND owner = $sub"}})
    assert ids(connect(host, "ann/2")) == [3]


def test_value_is_data_not_sql(owned: Callable[..., None], host: str) -> None:
    owned({"main.docs": {"select": "owner = $sub"}})
    assert ids(connect(host, "x' OR '1'='1/1")) == [4]


def test_missing_value_refuses_the_attach(owned: Callable[..., None], host: str) -> None:
    owned({"main.docs": {"select": "owner = $sub"}})
    with pytest.raises(duckdb.Error, match="sub"):
        connect(host, "anon")


def test_callbacks_see_the_context(server: Server, host: str) -> None:
    seen: list[dict[str, object]] = []

    def docs() -> pa.Table:
        seen.append(n6k_fusion.context())
        return DOCS

    database = Database()
    database.table("main.docs", docs, arrow_schema=DOCS.schema)
    server.add("d", database)
    run_within(connect(host, "ann/1"), "SELECT count(*) FROM d.main.docs")
    assert seen[-1] == {"sub": "ann", "tenant": 1}


def test_subclass_scan_sees_the_context(server: Server, host: str) -> None:
    class Mine(Database):
        def tables(self) -> dict[str, pa.Schema]:
            return {"main.docs": DOCS.schema}

        def scan(self, table: str, columns: list[str], filters: list[tuple[str, str, object]]) -> pa.Table:
            sub = n6k_fusion.context()["sub"]
            return DOCS.filter(pc.equal(DOCS["owner"], sub)).select(columns)

    server.add("d", Mine())
    assert ids(connect(host, "bob/1")) == [2]


def test_postgres_grant_reads_the_context(
    pg_tables: None, server: Server, host: str, statements: Callable[[], list[str]]
) -> None:
    server.add("d", postgres(public__users={"select": "tenant = $tenant"}))
    rows = run_within(connect(host, "ann/2"), "SELECT name FROM d.public.users")
    assert rows == [("bob",)]
    assert any('"tenant"' in s and "= 2)" in s for s in statements()), statements()


@pytest.mark.parametrize("sub", ["a'b", "a''b", "a\\'b", "zz\\' OR 1=1) --"])
def test_postgres_grant_matches_only_the_exact_user(pg_tables: None, server: Server, host: str, sub: str) -> None:
    others = ["a'b", "a''b", "a\\'b", "zz\\' OR 1=1) --", "ann"]
    with psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"], autocommit=True) as conn:
        conn.execute("DELETE FROM public.users")
        for i, name in enumerate(others):
            conn.execute("INSERT INTO public.users VALUES (%s, %s, 1)", [i, name])
    server.add("d", postgres(public__users={"select": "name = $sub"}))
    assert run_within(connect(host, f"{sub}/1"), "SELECT name FROM d.public.users") == [(sub,)]


def test_context_outside_a_callback_is_an_error() -> None:
    with pytest.raises(LookupError):
        n6k_fusion.context()
