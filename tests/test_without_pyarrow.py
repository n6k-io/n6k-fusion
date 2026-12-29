"""In a process where neither pyarrow nor numpy can be imported."""

import subprocess
import sys
from pathlib import Path

from helpers import client as plain_client
from helpers import listening, run_within

HOST = """
import sys

class Blocked:
    def find_spec(self, name, path=None, target=None):
        if name.partition(".")[0] in ("pyarrow", "numpy", "pandas", "polars"):
            raise ImportError(f"{name} is blocked")

sys.meta_path.insert(0, Blocked())

import contextlib
import socket
import uvicorn
from decimal import Decimal
from n6k_fusion import PythonDatabase, Server, session
from starlette.applications import Starlette
from starlette.routing import WebSocketRoute

db = PythonDatabase()
held = {"id": [1, 2], "price": [Decimal("1.50"), None]}

def save(rows):
    for row in rows.to_pylist():
        held["id"].append(row["id"])
        held["price"].append(row["price"])

@db.table("sales", returns={"id": int, "price": "DECIMAL(18,2)"}, primary_keys=["id"], on_insert=save)
def sales():
    return held

@sales.derive("top_sales")
def top(rows):
    return {"id": rows["id"][-1:]}

@db.rpc("simulate", returns={"n": int})
def simulate(sims: int):
    session()["last"] = sims
    return {"n": list(range(sims))}

server = Server()
server.add("db", db)

@contextlib.asynccontextmanager
async def lifespan(app):
    print("up", flush=True)
    yield

app = Starlette(routes=[WebSocketRoute("/ws", server.handle)], lifespan=lifespan)
uvicorn.Server(uvicorn.Config(app, log_level="warning")).run([socket.socket(fileno=int(sys.argv[1]))])
"""


def test_serve_query_and_write(tmp_path: Path) -> None:
    listener = listening()
    port, fd = listener.getsockname()[1], listener.fileno()
    (tmp_path / "host.py").write_text(HOST)
    process = subprocess.Popen(
        [sys.executable, str(tmp_path / "host.py"), str(fd)], pass_fds=[fd], stdout=subprocess.PIPE
    )
    try:
        assert process.stdout is not None and process.stdout.readline() == b"up\n"
        con = plain_client()
        con.execute(f"ATTACH 'n6k://127.0.0.1:{port}' AS db (TYPE n6k)")
        assert run_within(con, "SELECT sum(price), count(*) FROM db.sales") == [(1.5, 2)]
        assert run_within(con, "SELECT * FROM db.simulate(3)") == [(0,), (1,), (2,)]
        assert run_within(con, "INSERT INTO db.sales VALUES (3, 2.25)") == [(1,)]
        assert run_within(con, "SELECT * FROM db.top_sales") == [(3,)]
    finally:
        process.kill()
        process.wait()
