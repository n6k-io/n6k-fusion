import gc
import socket
import threading
import time
from collections.abc import Iterator

import duckdb
import pytest
import uvicorn
from n6k_server.extension import load_n6k
from starlette.applications import Starlette
from starlette.routing import WebSocketRoute

from n6k_fusion import Database, Server


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.fixture
def database() -> Database:
    return Database()


@pytest.fixture(autouse=True)
def released() -> Iterator[None]:
    """A server keeps its Postgres connections until collected; the tests together would use them all."""
    yield
    gc.collect()


@pytest.fixture
def server(database: Database) -> Server:
    """Serves ``database`` as ``db``."""
    server = Server()
    server.add("db", database)
    return server


@pytest.fixture
def server_url(server: Server) -> Iterator[str]:
    app = Starlette(routes=[WebSocketRoute("/ws", server.serve)])
    port = _free_port()
    uv = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=uv.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while not uv.started:
        if time.monotonic() > deadline:
            raise RuntimeError("uvicorn did not start")
        time.sleep(0.05)
    yield f"127.0.0.1:{port}"
    uv.should_exit = True
    thread.join(timeout=10)


@pytest.fixture
def client() -> Iterator[duckdb.DuckDBPyConnection]:
    con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
    con.install_extension("httpfs")
    con.load_extension("httpfs")
    load_n6k(con)
    yield con
    con.close()
